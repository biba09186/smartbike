"""Silver station_status -> Gold fact_station_status_15min (état de chaque station par quart d'heure).

  batch   : docker compose --profile jobs run --rm spark-job spark/gold/fact_station_status.py --once
  continu : ... spark/gold/fact_station_status.py --trigger "5 minutes"
"""
from spark.gold import gold_job
from spark.gold.transforms import status_15min


def build(spark, silver):
    return status_15min(silver, gold_job.load_dim_station(spark))


if __name__ == "__main__":
    gold_job.run("gold_fact_station_status", "station_status", "fact_station_status_15min", build)
