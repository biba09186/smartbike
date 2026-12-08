"""Silver trips -> Gold fact_trips_hourly (départs / arrivées de chaque station par heure).

  docker compose --profile jobs run --rm spark-job spark/gold/fact_trips.py --once

lookback 1 jour : un trajet parti la veille à 23 h 50 compte comme ARRIVÉE le jour suivant.
"""
from spark.gold import gold_job
from spark.gold.transforms import trips_hourly


def build(spark, silver):
    return trips_hourly(silver, gold_job.load_dim_station(spark))


if __name__ == "__main__":
    gold_job.run("gold_fact_trips", "trips", "fact_trips_hourly", build, lookback_days=1, default_max_files=200)
