"""Exporte un échantillon d'une table Delta en CSV sur la sortie standard (pour l'ouvrir dans Excel).

docker compose run --rm spark-job spark/tools/export_sample.py silver station_status 1000 > data/echantillon.csv
"""
import csv
import sys

from spark.common.spark_session import get_spark, table_path

layer, name = sys.argv[1], sys.argv[2]
n = int(sys.argv[3]) if len(sys.argv) > 3 else 1000
spark = get_spark("export_sample")
df = spark.read.format("delta").load(table_path(layer, name))
rows = df.limit(n).collect()
w = csv.writer(sys.stdout, delimiter=";")
w.writerow(df.columns)
for r in rows:
    w.writerow(["" if v is None else v for v in r])
