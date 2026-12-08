"""Affiche l'historique (SCD2) d'une station et un résumé de la dimension.

docker compose run --rm spark-job spark/tools/station_history.py 6140.05
"""
import sys

from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path

spark = get_spark("station_history")
dim = spark.read.format("delta").load(table_path("silver", "dim_station_scd2"))

print("\n=== Résumé de la dimension station ===")
dim.agg(F.count("*").alias("versions"),
        F.countDistinct("station_id").alias("stations"),
        F.sum(F.col("is_current").cast("int")).alias("versions_actuelles"),
        F.sum(F.col("capacity")).alias("places_totales_toutes_versions")).show()
dim.filter("is_current").groupBy("region").agg(F.count("*").alias("stations"),
                                               F.sum("capacity").alias("places")).orderBy(F.desc("stations")).show()

if len(sys.argv) > 1:
    short = sys.argv[1]
    print(f"=== Historique de la station {short} ===")
    (dim.filter(F.col("short_name") == short)
        .select("short_name", "name", "capacity", "valid_from", "valid_to", "is_current", "change_op")
        .orderBy("valid_from").show(truncate=False))
