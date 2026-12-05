"""Job Bronze -> Silver pour les trajets Citi Bike (même moteur que station_status).

  batch : spark-submit spark/silver/trips_silver.py --once
"""
from spark.silver.silver_job import SilverSpec, run
from spark.silver.trips_transform import DEDUP_KEY, SILVER_COLUMNS, parse_trips, trips_rules

SPEC = SilverSpec(
    name="trips",
    parse=parse_trips,
    rules=trips_rules,
    key=DEDUP_KEY,
    order=["kafka_partition", "kafka_offset"],
    columns=SILVER_COLUMNS,
)

if __name__ == "__main__":
    # Les fichiers Bronze des trajets sont gros : on en lit moins à la fois
    run(SPEC, default_max_files="10")
