"""Job Bronze -> Silver pour station_status (état des stations GBFS).

Toute la mécanique (qualité, quarantaine, déduplication, MERGE idempotent, rapport)
est dans silver_job.py ; ici on ne déclare que ce qui est propre à cette source.

  batch   : spark-submit spark/silver/station_status_silver.py --once
  continu : spark-submit spark/silver/station_status_silver.py
"""
from spark.quality.rules import station_status_rules
from spark.silver.silver_job import SilverSpec, run
from spark.silver.station_status_transform import DEDUP_KEY, SILVER_COLUMNS, parse_station_status

SPEC = SilverSpec(
    name="station_status",
    parse=parse_station_status,
    rules=station_status_rules,
    key=DEDUP_KEY,
    order=["observed_ts", "kafka_partition", "kafka_offset"],
    columns=SILVER_COLUMNS,
)

if __name__ == "__main__":
    run(SPEC)
