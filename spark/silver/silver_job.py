"""Moteur commun des jobs Bronze -> Silver (une seule implémentation pour toutes les sources).

Pour chaque micro-batch (foreachBatch) :
  1. parsing / typage (fonction propre à la source) ;
  2. règles qualité ligne à ligne -> QUARANTAINE avec la liste des règles violées ;
  3. déduplication dans le batch sur la clé métier ;
  4. MERGE insert-only dans Silver -> élimine aussi les doublons ENTRE batchs ;
  5. rapport qualité du batch (table commune silver/quality_report).

Exactly-once :
  - le checkpoint garantit que chaque fichier Bronze est lu ;
  - un batch rejoué après un crash : le MERGE insert-only n'insère rien de nouveau (idempotent),
    et les écritures append (quarantaine, rapport) utilisent txnAppId/txnVersion : Delta ignore
    une écriture déjà faite pour ce numéro de batch.
"""
import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from spark.common.spark_session import checkpoint_path, get_spark, table_path
from spark.common.streaming import add_trigger_args, get_run_id, mode_label, with_trigger
from spark.quality.rules import apply_rules, split_valid_invalid

REPORT = table_path("silver", "quality_report")
BRONZE_COLUMNS = ["kafka_key", "payload", "topic", "kafka_partition", "kafka_offset",
                  "kafka_ts", "ingestion_ts", "source"]

REPORT_SCHEMA = T.StructType([
    T.StructField("job", T.StringType()),
    T.StructField("batch_id", T.LongType()),
    T.StructField("processed_ts", T.TimestampType()),
    T.StructField("n_input", T.LongType()),
    T.StructField("n_rejected", T.LongType()),
    T.StructField("n_duplicates_in_batch", T.LongType()),
    T.StructField("n_inserted", T.LongType()),
    T.StructField("n_already_in_silver", T.LongType()),
    T.StructField("reject_rate", T.DoubleType()),
    T.StructField("reasons", T.MapType(T.StringType(), T.LongType())),
])


@dataclass
class SilverSpec:
    name: str                                   # ex. "station_status" -> silver/station_status
    parse: Callable[[DataFrame], DataFrame]     # Bronze -> colonnes typées (+ _json_ok)
    rules: Callable[[], list[tuple[str, Column]]]
    key: list[str]                              # clé métier de déduplication
    order: list                                 # en cas de doublon dans le batch : on garde le 1er
    columns: list[str]                          # colonnes de la table Silver
    partition_col: str = "event_date"
    # None => insert-only (la 1re version gagne : stations, trajets).
    # Nom de colonne => si la clé existe déjà, on REMPLACE la ligne quand la nouvelle version
    # est plus récente selon cette colonne (météo : la mesure définitive remplace la prévision).
    update_if_newer: str | None = None

    @property
    def job(self) -> str:
        return f"silver_{self.name}"


def dedup(df: DataFrame, key: list[str], order) -> DataFrame:
    """order : liste de noms de colonnes, OU fonction renvoyant des expressions de tri
    (ex. lambda: [F.desc("fetched_ts")]). La fonction est appelée ici, une fois Spark démarré :
    une expression comme F.desc(...) ne peut pas être créée avant le démarrage de Spark."""
    if callable(order):
        order = order()
    w = Window.partitionBy(*key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _idempotent_append(df: DataFrame, path: str, batch_id: int, app_id: str, partition_by=None):
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", app_id).option("txnVersion", batch_id))
    if partition_by:
        w = w.partitionBy(partition_by)
    w.save(path)


def ensure_table(spark: SparkSession, spec: SilverSpec, bronze_schema: T.StructType) -> None:
    empty = spark.createDataFrame([], bronze_schema)
    schema = spec.parse(empty).select(*spec.columns).schema
    (DeltaTable.createIfNotExists(spark)
        .location(table_path("silver", spec.name))
        .addColumns(schema)
        .partitionedBy(spec.partition_col)
        .execute())


def make_batch_processor(spec: SilverSpec, run_id: str = "local"):
    silver = table_path("silver", spec.name)
    quarantine = table_path("silver", f"{spec.name}_quarantine")

    def process(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        checked = apply_rules(spec.parse(batch), spec.rules()).persist()
        try:
            n_input = checked.count()
            if n_input == 0:
                return
            valid, invalid = split_valid_invalid(checked)

            # --- quarantaine : ligne brute + raisons du rejet
            rejected = (invalid.select(*BRONZE_COLUMNS, "rejection_reasons")
                        .withColumn("quarantine_ts", F.current_timestamp())
                        .withColumn("quarantine_date", F.to_date("quarantine_ts")))
            n_rejected = rejected.count()
            if n_rejected:
                _idempotent_append(rejected, quarantine, batch_id, f"{spec.job}_{run_id}_quarantine",
                                   "quarantine_date")

            # --- dédup dans le batch, puis MERGE insert-only (dédup entre batchs)
            n_valid = n_input - n_rejected
            deduped = dedup(valid, spec.key, spec.order).select(*spec.columns).persist()
            n_unique = deduped.count()
            n_inserted = n_updated = 0
            if n_unique:
                # MERGE limité aux partitions présentes dans le batch => pruning
                values = [r[0] for r in deduped.select(spec.partition_col).distinct().collect()]
                in_list = ",".join(f"DATE'{v.isoformat()}'" for v in values)
                cond = " AND ".join([f"t.{spec.partition_col} IN ({in_list})"] +
                                    [f"t.{k} = s.{k}" for k in spec.key])
                target = DeltaTable.forPath(spark, silver)
                merge = target.alias("t").merge(deduped.alias("s"), cond)
                if spec.update_if_newer:
                    c = spec.update_if_newer
                    merge = merge.whenMatchedUpdateAll(condition=f"s.{c} > t.{c}")
                merge.whenNotMatchedInsertAll().execute()
                metrics = target.history(1).select("operationMetrics").first()[0]
                n_inserted = int(metrics.get("numTargetRowsInserted", 0))
                n_updated = int(metrics.get("numTargetRowsUpdated", 0))
            deduped.unpersist()

            # --- rapport qualité
            reasons = {r["reason"]: r["n"] for r in
                       invalid.select(F.explode("rejection_reasons").alias("reason"))
                              .groupBy("reason").agg(F.count("*").alias("n")).collect()}
            report = spark.createDataFrame([(
                spec.job, batch_id, datetime.now(timezone.utc).replace(tzinfo=None), n_input,
                n_rejected, n_valid - n_unique, n_inserted, n_unique - n_inserted,
                round(n_rejected / n_input, 6), reasons,
            )], REPORT_SCHEMA)
            _idempotent_append(report, REPORT, batch_id, f"{spec.job}_{run_id}_report")

            print(f"[{spec.job}] batch {batch_id} : {n_input} lus | {n_rejected} en quarantaine "
                  f"| {n_valid - n_unique} doublons dans le batch | {n_unique - n_inserted} déjà en Silver "
                  f"| {n_inserted} insérés"
                  + (f" | {n_updated} mis à jour" if spec.update_if_newer else "")
                  + f" | raisons={reasons}", flush=True)
        finally:
            checked.unpersist()

    return process


def run(spec: SilverSpec, default_max_files: str = "200") -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-files", default=default_max_files, help="fichiers Bronze max par micro-batch")
    add_trigger_args(ap, default_interval="1 minute")
    args = ap.parse_args()

    spark = get_spark(spec.job)
    bronze_path = table_path("bronze", spec.name)
    stream = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", args.max_files)
              .load(bronze_path))
    ensure_table(spark, spec, stream.schema)
    run_id = get_run_id(spark, checkpoint_path(spec.job))

    writer = (stream.writeStream
              .foreachBatch(make_batch_processor(spec, run_id))
              .option("checkpointLocation", checkpoint_path(spec.job))
              .queryName(spec.job))
    print(f"[{spec.job}] {bronze_path} -> {table_path('silver', spec.name)} | mode {mode_label(args)} | run {run_id}",
          flush=True)
    query = with_trigger(writer, args).start()
    query.awaitTermination()
    print(f"[{spec.job}] terminé.", flush=True)
