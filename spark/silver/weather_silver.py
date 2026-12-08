"""Job Bronze -> Silver pour la météo horaire (même moteur que les stations et les trajets).

Particularité : une même heure peut arriver plusieurs fois (prévision puis archive définitive,
ou appel répété en mode live). On garde la version la plus RÉCENTE (fetched_ts) :
  - dans le batch : tri décroissant sur fetched_ts ;
  - entre batchs : MERGE avec mise à jour si la nouvelle version est plus récente.

  batch : spark-submit spark/silver/weather_silver.py --once
"""
from pyspark.sql import functions as F

from spark.silver.silver_job import SilverSpec, run
from spark.silver.weather_transform import DEDUP_KEY, SILVER_COLUMNS, parse_weather, weather_rules

SPEC = SilverSpec(
    name="weather",
    parse=parse_weather,
    rules=weather_rules,
    key=DEDUP_KEY,
    # lambda : le tri décroissant est construit plus tard, quand Spark est démarré
    order=lambda: [F.desc("fetched_ts"), F.desc("kafka_offset")],
    columns=SILVER_COLUMNS,
    update_if_newer="fetched_ts",
)

if __name__ == "__main__":
    run(SPEC)
