"""Construit les dimensions Gold (petites tables, reconstruites entièrement à chaque lancement).

  docker compose --profile jobs run --rm spark-job spark/gold/dimensions.py

  - dim_date         : 2026-2027, jour de la semaine, week-end, jours fériés US
  - dim_time         : 96 quarts d'heure, période (nuit, pointe du matin, journée, pointe du soir, soirée)
  - dim_station      : versions SCD2 des stations (Silver dim_station_scd2) + station inconnue (-1)
  - dim_weather_hour : météo de chaque heure (Silver weather) + classes pluie / température

À relancer quand le référentiel des stations ou la météo ont changé (AVANT les faits).
"""
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path
from spark.gold.transforms import build_dim_date, build_dim_station, build_dim_time, build_dim_weather_hour


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path("gold", name))
    print(f"[gold_dimensions] {name:<17} : {df.sparkSession.read.format('delta').load(table_path('gold', name)).count():>6} lignes")


def main():
    spark = get_spark("gold_dimensions")
    save(build_dim_date(spark), "dim_date")
    save(build_dim_time(spark), "dim_time")
    save(build_dim_station(spark.read.format("delta").load(table_path("silver", "dim_station_scd2"))), "dim_station")
    weather = spark.read.format("delta").load(table_path("silver", "weather"))
    save(build_dim_weather_hour(weather), "dim_weather_hour")
    spark.read.format("delta").load(table_path("gold", "dim_date")).filter("is_holiday") \
        .select("date", "day_name", "holiday_name").orderBy("date").show(30, truncate=False)


if __name__ == "__main__":
    main()
