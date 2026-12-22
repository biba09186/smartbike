"""Bronze CDC -> Silver : historique des stations en SCD type 2 (dimension à versions).

Chaque événement Debezium (op = r snapshot, c création, u mise à jour, d suppression) sur
referentiel.stations produit, si les attributs ont réellement changé :
  - la FERMETURE de la version courante (valid_to = date du changement, is_current = false) ;
  - une NOUVELLE version (valid_from = date du changement, valid_to = NULL, is_current = true).
Une suppression ferme la version courante sans en créer de nouvelle.

Idempotence (un batch rejoué ne crée pas de version en double) :
  - un événement dont les attributs sont identiques à la version courante est ignoré ;
  - un événement antérieur ou égal au début de la version courante est ignoré (déjà appliqué) ;
  - l'insertion se fait par MERGE sur (station_id, valid_from).

  batch : spark-submit spark/silver/stations_scd2.py --once
"""
import argparse

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from spark.common.spark_session import checkpoint_path, get_spark, table_path
from spark.common.streaming import add_trigger_args, mode_label, with_trigger

JOB = "silver_dim_station"
BRONZE = table_path("bronze", "referentiel_cdc")
TARGET = table_path("silver", "dim_station_scd2")
TOPIC = "pg.referentiel.stations"

ROW = T.StructType([
    T.StructField("station_id", T.StringType()), T.StructField("short_name", T.StringType()),
    T.StructField("name", T.StringType()), T.StructField("capacity", T.IntegerType()),
    T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType()),
    T.StructField("region", T.StringType()), T.StructField("zone", T.StringType()),
    T.StructField("is_active", T.BooleanType()), T.StructField("updated_at", T.StringType()),
])
ENVELOPE = T.StructType([
    T.StructField("before", ROW), T.StructField("after", ROW), T.StructField("op", T.StringType()),
    T.StructField("source", T.StructType([T.StructField("ts_ms", T.LongType())])),
])
ATTRS = ["short_name", "name", "capacity", "lat", "lon", "region", "zone", "is_active"]

SCD2_SCHEMA = T.StructType(
    [T.StructField("station_id", T.StringType())]
    + [f for f in ROW.fields if f.name in ATTRS]
    + [T.StructField("attr_hash", T.StringType()), T.StructField("valid_from", T.TimestampType()),
       T.StructField("valid_to", T.TimestampType()), T.StructField("is_current", T.BooleanType()),
       T.StructField("change_op", T.StringType()), T.StructField("kafka_offset", T.LongType())])


def parse_events(bronze: DataFrame) -> DataFrame:
    e = F.from_json("payload", ENVELOPE)
    df = bronze.filter(F.col("topic") == TOPIC).withColumn("e", e)
    out = df.select(
        F.coalesce("e.after.station_id", "e.before.station_id").alias("station_id"),
        F.col("e.op").alias("change_op"),
        *[F.col(f"e.after.{a}").alias(a) for a in ATTRS],
        # date du changement : updated_at de la ligne (heure métier), sinon heure du commit
        F.coalesce(F.to_timestamp("e.after.updated_at"),
                   F.timestamp_millis("e.source.ts_ms")).alias("change_ts"),
        "kafka_offset",
    )
    return out.withColumn("attr_hash", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(a).cast("string"),
                                                                        F.lit("∅")) for a in ATTRS]), 256))


def apply_scd2(events: DataFrame, spark) -> dict:
    target = DeltaTable.forPath(spark, TARGET)
    current = (target.toDF().filter("is_current")
               .select("station_id", F.col("attr_hash").alias("cur_hash"),
                       F.col("valid_from").alias("cur_from")))
    w = Window.partitionBy("station_id").orderBy("kafka_offset")
    ev = (events.join(current, "station_id", "left")
          .withColumn("prev_hash", F.coalesce(F.lag("attr_hash").over(w), F.col("cur_hash")))
          # déjà appliqué (rejeu) ou sans changement réel => ignoré
          .filter(F.col("cur_from").isNull() | (F.col("change_ts") > F.col("cur_from")))
          .filter((F.col("change_op") == "d") | F.col("prev_hash").isNull()
                  | (F.col("attr_hash") != F.col("prev_hash"))))
    ev = ev.withColumn("next_ts", F.lead("change_ts").over(w)).persist()
    n_effective = ev.count()
    stats = {"evenements_utiles": n_effective, "versions_fermees": 0, "versions_creees": 0}
    if n_effective == 0:
        ev.unpersist()
        return stats

    # 1) fermer la version courante avec la date du 1er changement de chaque station
    first = ev.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").select("station_id", "change_ts")
    (target.alias("t").merge(first.alias("s"), "t.station_id = s.station_id AND t.is_current")
        .whenMatchedUpdate(condition="s.change_ts > t.valid_from",
                           set={"valid_to": "s.change_ts", "is_current": "false"})
        .execute())
    stats["versions_fermees"] = int(target.history(1).first()["operationMetrics"].get("numTargetRowsUpdated", 0))

    # 2) insérer les nouvelles versions (pas pour une suppression)
    versions = (ev.filter(F.col("change_op") != "d")
                .select("station_id", *ATTRS, "attr_hash", F.col("change_ts").alias("valid_from"),
                        F.col("next_ts").alias("valid_to"), F.col("next_ts").isNull().alias("is_current"),
                        "change_op", "kafka_offset"))
    (target.alias("t").merge(versions.alias("s"),
                             "t.station_id = s.station_id AND t.valid_from = s.valid_from")
        .whenNotMatchedInsertAll().execute())
    stats["versions_creees"] = int(target.history(1).first()["operationMetrics"].get("numTargetRowsInserted", 0))
    ev.unpersist()
    return stats


def process(batch: DataFrame, batch_id: int) -> None:
    events = parse_events(batch).filter(F.col("station_id").isNotNull()).persist()
    n = events.count()
    if n:
        stats = apply_scd2(events, batch.sparkSession)
        print(f"[{JOB}] batch {batch_id} : {n} événements CDC | {stats}", flush=True)
    events.unpersist()


def main():
    ap = argparse.ArgumentParser()
    add_trigger_args(ap, default_interval="1 minute")
    args = ap.parse_args()
    spark = get_spark(JOB)
    (DeltaTable.createIfNotExists(spark).location(TARGET).addColumns(SCD2_SCHEMA).execute())
    # skipChangeCommits : ignorer les réécritures de Bronze faites par la procédure d'effacement RGPD
    stream = spark.readStream.format("delta").option("skipChangeCommits", "true").load(BRONZE)
    writer = (stream.writeStream.foreachBatch(process)
              .option("checkpointLocation", checkpoint_path(JOB)).queryName(JOB))
    print(f"[{JOB}] {BRONZE} ({TOPIC}) -> {TARGET} | mode {mode_label(args)}", flush=True)
    with_trigger(writer, args).start().awaitTermination()
    print(f"[{JOB}] terminé.", flush=True)


if __name__ == "__main__":
    main()
