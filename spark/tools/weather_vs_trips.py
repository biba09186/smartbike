"""La pluie fait-elle baisser l'usage du vélo ? Croisement Silver météo x Silver trajets.

docker compose run --rm spark-job spark/tools/weather_vs_trips.py
"""
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path

spark = get_spark("weather_vs_trips")
trips = spark.read.format("delta").load(table_path("silver", "trips"))
weather = spark.read.format("delta").load(table_path("silver", "weather"))

# --- 1. Par JOUR : trajets vs pluie et température
daily_trips = trips.groupBy("event_date").agg(F.count("*").alias("trajets"))
daily_weather = weather.groupBy("event_date").agg(
    F.round(F.sum("precipitation_mm"), 1).alias("pluie_mm"),
    F.round(F.avg("temperature_c"), 1).alias("temp_moy_c"),
    F.round(F.max("wind_kmh"), 0).alias("vent_max_kmh"),
)
daily = (daily_trips.join(daily_weather, "event_date")
         .withColumn("jour", F.date_format("event_date", "E"))
         .withColumn("week_end", F.dayofweek("event_date").isin(1, 7))
         .orderBy("event_date"))
print("\n=== Trajets et météo, jour par jour ===")
daily.select("event_date", "jour", "trajets", "pluie_mm", "temp_moy_c", "vent_max_kmh").show(31, False)

corr = daily.filter(~F.col("week_end")).stat.corr("trajets", "pluie_mm")
print(f"Corrélation trajets / pluie (jours de semaine) : {corr:.2f}  "
      "(-1 = la pluie fait fortement baisser les trajets, 0 = aucun lien)")

# --- 2. Par HEURE : un départ a-t-il lieu sous la pluie ?
hourly_trips = (trips.withColumn("observation_ts", F.date_trunc("hour", "started_at"))
                .groupBy("observation_ts").agg(F.count("*").alias("trajets")))
hourly = hourly_trips.join(weather.select("observation_ts", "hour", "is_rainy"), "observation_ts")
comparison = (hourly.filter(F.col("hour").between(7, 20))
              .groupBy("is_rainy").agg(F.count("*").alias("heures"),
                                       F.round(F.avg("trajets"), 0).alias("trajets_moyens_par_heure"))
              .orderBy("is_rainy"))
print("\n=== Entre 7 h et 20 h : trajets moyens par heure, avec ou sans pluie ===")
comparison.show()
rows = {r["is_rainy"]: r["trajets_moyens_par_heure"] for r in comparison.collect()}
if rows.get(True) and rows.get(False):
    print(f"=> Une heure de pluie compte en moyenne {100 * (1 - rows[True] / rows[False]):.0f} % "
          f"de trajets en moins qu'une heure sèche.")
