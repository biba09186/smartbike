"""Moteur commun des faits Gold : Silver (flux) -> Gold, recalcul des JOURS touchés.

Pour chaque micro-batch de nouvelles lignes Silver :
  1. on regarde quels jours (partition event_date) sont concernés (+ `lookback_days` jours après,
     pour les calculs qui débordent sur le jour suivant, ex. un trajet parti à 23 h 50) ;
  2. on relit dans Silver TOUTES les lignes de ces jours (+ `lookback_days` jours avant) ;
  3. on recalcule les agrégats et on REMPLACE ces jours dans Gold (replaceWhere).

Pourquoi recalculer le jour entier ? Un agrégat (moyenne du quart d'heure, départs de l'heure)
dépend de toutes les lignes de la période : on ne peut pas juste « ajouter » les nouvelles.
Le résultat ne dépend que du contenu de Silver => rejouer un batch donne exactement la même
table (idempotent), et un rejeu complet (checkpoint supprimé) reconstruit Gold à l'identique.
"""
import argparse
from datetime import timedelta
from typing import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark.common.spark_session import checkpoint_path, get_spark, table_path
from spark.common.streaming import add_trigger_args, mode_label, with_trigger

Builder = Callable[[SparkSession, DataFrame], DataFrame]


def write_days(df: DataFrame, target: str, days: list) -> None:
    """Remplace les partitions event_date `days` de la table cible (la crée si besoin)."""
    spark = df.sparkSession
    writer = df.write.format("delta").partitionBy("event_date")
    if DeltaTable.isDeltaTable(spark, target):
        cond = "event_date IN (" + ", ".join(f"DATE'{d}'" for d in days) + ")"
        writer.mode("overwrite").option("replaceWhere", cond).save(target)
    else:
        writer.mode("overwrite").save(target)


def run(job: str, source_name: str, target_name: str, build: Builder,
        lookback_days: int = 0, default_max_files: int = 1000) -> None:
    ap = argparse.ArgumentParser()
    add_trigger_args(ap, default_interval="5 minutes")
    ap.add_argument("--max-files", type=int, default=default_max_files,
                    help="nombre max de fichiers Silver lus par micro-batch")
    args = ap.parse_args()

    spark = get_spark(job)
    source, target = table_path("silver", source_name), table_path("gold", target_name)

    def process(batch: DataFrame, batch_id: int) -> None:
        new_days = {r[0] for r in batch.select("event_date").distinct().collect() if r[0] is not None}
        if not new_days:
            return
        # un nouveau trajet du jour J peut changer les ARRIVÉES de J+1 => J+1 est aussi recalculé ;
        # recalculer un jour demande de relire les `lookback_days` jours d'avant.
        shift = lambda ds, sign: {d + sign * timedelta(days=k) for d in ds for k in range(1, lookback_days + 1)}
        days = sorted(new_days | shift(new_days, +1))
        read_days = sorted(set(days) | shift(days, -1))
        silver = (spark.read.format("delta").load(source)
                  .filter(F.col("event_date").isin(read_days)))
        out = build(spark, silver).filter(F.col("event_date").isin(days)).persist()
        n = out.count()
        write_days(out, target, days)
        out.unpersist()
        print(f"[{job}] batch {batch_id} : {len(days)} jour(s) recalculé(s) "
              f"({days[0]} -> {days[-1]}) | {n} lignes Gold", flush=True)

    stream = spark.readStream.format("delta").option("maxFilesPerTrigger", args.max_files).load(source)
    writer = (stream.writeStream.foreachBatch(process)
              .option("checkpointLocation", checkpoint_path(job)).queryName(job))
    print(f"[{job}] {source} -> {target} | mode {mode_label(args)}", flush=True)
    with_trigger(writer, args).start().awaitTermination()
    print(f"[{job}] terminé.", flush=True)


def load_dim_station(spark: SparkSession) -> DataFrame:
    return spark.read.format("delta").load(table_path("gold", "dim_station"))
