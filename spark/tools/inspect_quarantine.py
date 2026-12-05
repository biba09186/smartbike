"""Analyse des trajets en quarantaine pour une raison donnée.
spark-submit spark/tools/inspect_quarantine.py trips depart_hors_zone
"""
import sys
from pyspark.sql import functions as F
from spark.common.spark_session import get_spark, table_path

name, reason = sys.argv[1], sys.argv[2]
spark = get_spark("inspect_quarantine")
q = spark.read.format("delta").load(table_path("silver", f"{name}_quarantine")) \
    .filter(F.array_contains("rejection_reasons", reason))
j = lambda f: F.get_json_object("payload", f"$.{f}")
d = q.select(j("start_lat").alias("lat"), j("start_lng").alias("lng"), j("start_station_name").alias("station"),
             j("rideable_type").alias("type"), j("started_at").alias("depart"), j("ended_at").alias("arrivee"))
print(f"\n=== {reason} : {q.count()} lignes ===")
d.groupBy(F.col("lat").isNull().alias("lat_vide"), F.col("station").isNull().alias("station_vide")).count().show()
d.groupBy("station").count().orderBy(F.desc("count")).show(8, truncate=False)
d.show(8, truncate=False)
