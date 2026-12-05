"""Enquête : une même station a-t-elle plusieurs identifiants entre départs et arrivées ?"""
from pyspark.sql import functions as F
from spark.common.spark_session import get_spark, table_path

spark = get_spark("inspect_station_ids")
t = spark.read.format("delta").load(table_path("silver", "trips"))
for name in ["E 17 St & Broadway", "Lafayette St & Astor Pl", "Amsterdam Ave & W 82 St"]:
    print(f"\n### {name}")
    d = t.filter(F.col("start_station_name") == name).groupBy(F.col("start_station_id").alias("id")).agg(F.count("*").alias("departs"))
    a = t.filter(F.col("end_station_name") == name).groupBy(F.col("end_station_id").alias("id")).agg(F.count("*").alias("arrivees"))
    d.join(a, "id", "full").show(truncate=False)
names = t.select(F.col("start_station_id").alias("id"), F.col("start_station_name").alias("n")) \
    .union(t.select("end_station_id", "end_station_name")).filter("id is not null").distinct()
multi = names.groupBy("n").agg(F.collect_set("id").alias("ids")).filter(F.size("ids") > 1)
print("Noms de station avec plusieurs identifiants :", multi.count())
multi.show(10, truncate=False)
ids = names.groupBy("id").agg(F.collect_set("n").alias("noms")).filter(F.size("noms") > 1)
print("Identifiants avec plusieurs noms :", ids.count())
ids.show(10, truncate=False)
