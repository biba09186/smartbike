"""Exploration rapide des valeurs de Bronze station_status (aide au calibrage des règles qualité)."""
from pyspark.sql import functions as F
from spark.common.spark_session import get_spark, table_path

spark = get_spark("explore_bronze")
df = spark.read.format("delta").load(table_path("bronze", "station_status"))
j = lambda f: F.get_json_object("payload", f"$.{f}")
p = df.select(
    j("station_id").alias("sid"),
    j("last_reported").cast("long").alias("lr"),
    j("num_bikes_available").cast("int").alias("bikes"),
    j("num_docks_available").cast("int").alias("docks"),
    j("is_installed").cast("int").alias("inst"),
    F.to_timestamp(j("fetched_at")).alias("obs"),
)
print("lignes:", p.count(), "| couples (station,last_reported) distincts:", p.select("sid", "lr").distinct().count())
p.select(F.min("lr"), F.max("lr"), F.min("bikes"), F.max("bikes"), F.min("docks"), F.max("docks")).show()
p.withColumn("age_h", (F.col("obs").cast("long") - F.col("lr")) / 3600) \
 .select(F.expr("percentile(age_h, array(0.5, 0.9, 0.99))").alias("age_heures_p50_p90_p99"),
         F.sum(F.when(F.col("lr") < 1356998400, 1).otherwise(0)).alias("lr_avant_2013"),
         F.sum(F.when(F.col("inst") == 0, 1).otherwise(0)).alias("non_installees")).show(truncate=False)
