"""Maintenance Delta des tables de faits Gold : OPTIMIZE + Z-ORDER, avec temps de réponse MESURÉ.

  - OPTIMIZE regroupe les petits fichiers écrits par les micro-batchs en gros fichiers ;
  - ZORDER BY (station_sk) range les lignes d'une même station ensemble : Spark saute les fichiers
    inutiles (data skipping) quand on filtre sur une station ;
  - EXPLAIN montre que les petites dimensions sont jointes en BROADCAST (pas de shuffle).

  docker compose --profile jobs run --rm spark-job spark/tools/optimize_gold.py
"""
import time

from delta.tables import DeltaTable

from spark.common.spark_session import get_spark, table_path
from spark.gold.cube import CUBE_TRAJETS, TABLES

FACT = "fact_trips_hourly"
POINT = "SELECT hour, SUM(departures) FROM fact_trips_hourly WHERE station_sk = {sk} GROUP BY hour"


def files(spark, name):
    d = spark.sql(f"DESCRIBE DETAIL delta.`{table_path('gold', name)}`").first()
    return d["numFiles"], d["sizeInBytes"] / 1e6


def timed(spark, sql, runs=3):
    best = None
    for _ in range(runs):
        spark.catalog.clearCache()
        t0 = time.time()
        spark.sql(sql).collect()
        best = min(best or 1e9, time.time() - t0)
    return best


def register(spark):
    for t in TABLES:
        spark.read.format("delta").load(table_path("gold", t)).createOrReplaceTempView(t)


def main():
    spark = get_spark("optimize_gold")
    register(spark)
    sk = spark.sql("SELECT station_sk FROM fact_trips_hourly GROUP BY station_sk ORDER BY COUNT(*) DESC LIMIT 1").first()[0]
    n0, mb0 = files(spark, FACT)
    cube0, point0 = timed(spark, CUBE_TRAJETS), timed(spark, POINT.format(sk=sk))

    DeltaTable.forPath(spark, table_path("gold", FACT)).optimize().executeZOrderBy("station_sk")
    register(spark)
    n1, mb1 = files(spark, FACT)
    cube1, point1 = timed(spark, CUBE_TRAJETS), timed(spark, POINT.format(sk=sk))

    print(f"\n[optimize] {FACT} : {n0} fichiers ({mb0:.0f} Mo) -> {n1} fichiers ({mb1:.0f} Mo)", flush=True)
    print(f"[optimize] cube trajets (GROUP BY CUBE, 3 jointures) : {cube0:.1f} s -> {cube1:.1f} s", flush=True)
    print(f"[optimize] requête d'une station (filtre station_sk) : {point0:.2f} s -> {point1:.2f} s", flush=True)
    plan = spark.sql(CUBE_TRAJETS)._jdf.queryExecution().executedPlan().toString()
    print(f"[optimize] EXPLAIN : {plan.count('BroadcastHashJoin')} jointure(s) en broadcast, "
          f"{plan.count('SortMergeJoin')} jointure(s) avec shuffle (SortMergeJoin)", flush=True)


if __name__ == "__main__":
    main()
