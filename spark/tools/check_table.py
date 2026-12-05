"""Inspection rapide d'une table Delta.

docker compose run --rm spark-bronze /opt/spark/bin/spark-submit \
    /opt/smartbike/spark/tools/check_table.py bronze station_status
"""
import sys

from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path

layer, name = sys.argv[1], sys.argv[2]
spark = get_spark("check_table")
df = spark.read.format("delta").load(table_path(layer, name))

print(f"\n=== {layer}.{name} : {df.count():,} lignes ===")
df.printSchema()
if "source" in df.columns and "ingestion_ts" in df.columns:
    df.groupBy("source").agg(
        F.count("*").alias("lignes"),
        F.min("ingestion_ts").alias("premiere_ingestion"),
        F.max("ingestion_ts").alias("derniere_ingestion"),
    ).show(truncate=False)
df.show(3, truncate=120)
spark.sql(f"DESCRIBE HISTORY delta.`{table_path(layer, name)}`") \
    .select("version", "timestamp", "operation").show(5, truncate=False)
