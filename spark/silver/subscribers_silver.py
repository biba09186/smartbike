"""Bronze CDC (déjà pseudonymisé) -> Silver : état ACTUEL de chaque abonné, sans historique.

Contrairement aux stations (SCD2, on garde toutes les versions), on ne garde ici que la dernière
version : conserver l'historique des changements d'un abonné n'a pas de finalité (minimisation).
Une suppression dans PostgreSQL (op = d) SUPPRIME la ligne de Silver.

  batch : spark-submit spark/silver/subscribers_silver.py --once
"""
import argparse

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from spark.common.spark_session import checkpoint_path, get_spark, table_path
from spark.common.streaming import add_trigger_args, mode_label, with_trigger
from spark.rgpd.pseudo import SAFE_ENVELOPE, TOPIC

JOB = "silver_subscribers"
BRONZE = table_path("bronze", "referentiel_cdc")
TARGET = table_path("silver", "subscribers")
ATTRS = ["age_band", "home_zone", "plan", "consent_marketing", "signup_month"]
SCHEMA = T.StructType(
    [T.StructField("subscriber_key", T.StringType())]
    + [f for f in SAFE_ENVELOPE["after"].dataType.fields if f.name in ATTRS]
    + [T.StructField("updated_at", T.TimestampType()), T.StructField("kafka_offset", T.LongType())])


def latest_events(bronze: DataFrame) -> DataFrame:
    """Dernier événement de chaque abonné dans le batch."""
    e = F.from_json("payload", SAFE_ENVELOPE)
    ev = (bronze.filter(F.col("topic") == TOPIC).withColumn("e", e)
          .select(F.coalesce("e.after.subscriber_key", "e.before.subscriber_key").alias("subscriber_key"),
                  F.col("e.op").alias("op"), *[F.col(f"e.after.{a}").alias(a) for a in ATTRS],
                  F.to_timestamp("e.after.updated_at").alias("updated_at"), "kafka_offset")
          .filter(F.col("subscriber_key").isNotNull()))
    w = Window.partitionBy("subscriber_key").orderBy(F.col("kafka_offset").desc())
    return ev.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply(events: DataFrame, spark) -> dict:
    target = DeltaTable.forPath(spark, TARGET)
    (target.alias("t").merge(events.alias("s"), "t.subscriber_key = s.subscriber_key")
        .whenMatchedDelete(condition="s.op = 'd'")
        .whenMatchedUpdate(condition="s.kafka_offset > t.kafka_offset",
                           set={c: f"s.{c}" for c in ATTRS + ["updated_at", "kafka_offset"]})
        .whenNotMatchedInsert(condition="s.op != 'd'",
                              values={c: f"s.{c}" for c in ["subscriber_key"] + ATTRS + ["updated_at", "kafka_offset"]})
        .execute())
    m = target.history(1).first()["operationMetrics"]
    return {k: int(m.get(f"numTarget{v}", 0)) for k, v in
            [("inseres", "RowsInserted"), ("mis_a_jour", "RowsUpdated"), ("supprimes", "RowsDeleted")]}


def process(batch: DataFrame, batch_id: int) -> None:
    events = latest_events(batch).persist()
    n = events.count()
    if n:
        print(f"[{JOB}] batch {batch_id} : {n} abonnés concernés | {apply(events, batch.sparkSession)}", flush=True)
    events.unpersist()


def main():
    ap = argparse.ArgumentParser()
    add_trigger_args(ap, default_interval="1 minute")
    args = ap.parse_args()
    spark = get_spark(JOB)
    DeltaTable.createIfNotExists(spark).location(TARGET).addColumns(SCHEMA).execute()
    # skipChangeCommits : ignorer les réécritures de Bronze faites par la procédure d'effacement
    stream = spark.readStream.format("delta").option("skipChangeCommits", "true").load(BRONZE)
    writer = (stream.writeStream.foreachBatch(process)
              .option("checkpointLocation", checkpoint_path(JOB)).queryName(JOB))
    print(f"[{JOB}] {BRONZE} ({TOPIC}) -> {TARGET} | mode {mode_label(args)}", flush=True)
    with_trigger(writer, args).start().awaitTermination()
    print(f"[{JOB}] terminé.", flush=True)


if __name__ == "__main__":
    main()
