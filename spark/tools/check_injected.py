"""Vérifie où sont arrivés les messages piégés d'un RUN_ID (voir ingestion/inject_test_messages.py).

spark-submit spark/tools/check_injected.py <RUN_ID>
"""
import sys

from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path

run = sys.argv[1]
prefix = f"TEST-{run}-"
spark = get_spark("check_injected")

silver = spark.read.format("delta").load(table_path("silver", "station_status")) \
    .filter(F.col("station_id").startswith(prefix))
quarantine = spark.read.format("delta").load(table_path("silver", "station_status_quarantine")) \
    .filter(F.col("kafka_key").startswith(prefix))

print(f"\n=== Messages piégés {prefix}* ===")
print("SILVER :")
silver.select("station_id", "num_bikes_available", "last_reported_ts").show(truncate=False)
print("QUARANTAINE :")
quarantine.select("kafka_key", "rejection_reasons").orderBy("kafka_key").show(truncate=False)

n_s, n_q = silver.count(), quarantine.count()
ok = n_s == 1 and n_q == 4
print(f"RÉSULTAT : {n_s} ligne(s) en Silver (attendu 1), {n_q} en quarantaine (attendu 4) "
      f"=> {'✅ TEST RÉUSSI' if ok else '❌ TEST ÉCHOUÉ'}")
sys.exit(0 if ok else 1)
