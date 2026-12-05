"""Exploration de l'historique des trajets (table Silver) : les chiffres clés pour comprendre le problème.

docker compose run --rm spark-job spark/tools/explore_trips.py
Les résultats sont aussi écrits en CSV (séparateur ;) dans /opt/smartbike/out si le dossier est monté.
"""
import csv
import os

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.common.spark_session import get_spark, table_path

OUT = os.getenv("EXPLORE_OUT", "/opt/smartbike/out")
spark = get_spark("explore_trips")
trips = spark.read.format("delta").load(table_path("silver", "trips")).cache()


def save(df, name, n=1000):
    rows = df.limit(n).collect()
    if os.path.isdir(OUT):
        with open(os.path.join(OUT, f"exploration_{name}.csv"), "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(df.columns)
            w.writerows([[("" if v is None else v) for v in r] for r in rows])


def show(title, df, n=20):
    print(f"\n=== {title} ===")
    df.show(n, truncate=False)


total = trips.count()
print(f"\n##### EXPLORATION DES TRAJETS : {total:,} trajets #####")

g = trips.agg(
    F.min("started_at").alias("premier_depart"), F.max("started_at").alias("dernier_depart"),
    F.countDistinct("start_station_id").alias("stations_depart"),
    F.expr("percentile(duration_min, 0.5)").alias("duree_mediane_min"),
    F.round(F.avg("duration_min"), 1).alias("duree_moyenne_min"),
    F.round(F.avg(F.when(F.col("start_station_id").isNull() | F.col("end_station_id").isNull(), 1)
                   .otherwise(0)) * 100, 2).alias("pct_sans_station"),
)
show("Vue générale", g)

by_type = trips.groupBy("member_casual", "rideable_type").count() \
    .withColumn("pct", F.round(F.col("count") * 100 / total, 1)).orderBy(F.desc("count"))
show("Abonnés / occasionnels et type de vélo", by_type)
save(by_type, "types")

by_day = trips.groupBy("event_date").count().orderBy("event_date")
show("Trajets par jour", by_day, 31)
save(by_day, "par_jour")

by_hour = (trips.withColumn("week_end", F.dayofweek("started_at").isin(1, 7))
           .groupBy("start_hour").pivot("week_end", [False, True]).count()
           .withColumnRenamed("false", "semaine").withColumnRenamed("true", "week_end")
           .orderBy("start_hour"))
show("Départs par heure (semaine vs week-end) : les heures de pointe", by_hour, 24)
save(by_hour, "par_heure")

top = (trips.filter(F.col("start_station_id").isNotNull())
       .groupBy("start_station_id", "start_station_name").count().orderBy(F.desc("count")))
show("Top 15 des stations de départ", top, 15)
save(top, "top_stations", 50)

# Déséquilibre : départs - arrivées par station => les stations qui se vident / se remplissent
# Nom de chaque station pris dans les départs ET les arrivées (une station peut n'avoir que des arrivées)
names = (trips.select(F.col("start_station_id").alias("station_id"), F.col("start_station_name").alias("station"))
         .union(trips.select("end_station_id", "end_station_name"))
         .filter("station_id IS NOT NULL AND station IS NOT NULL")
         .groupBy("station_id").agg(F.first("station").alias("station")))
dep = trips.filter(F.col("start_station_id").isNotNull()) \
    .groupBy(F.col("start_station_id").alias("station_id")).agg(F.count("*").alias("departs"))
arr = trips.filter(F.col("end_station_id").isNotNull()) \
    .groupBy(F.col("end_station_id").alias("station_id")).agg(F.count("*").alias("arrivees"))
flux = (dep.join(arr, "station_id", "full").fillna(0, ["departs", "arrivees"])
        .join(names, "station_id", "left")
        .withColumn("flux_net", F.col("arrivees") - F.col("departs")))
print("Stations ayant plusieurs identifiants (doit être 0 après normalisation) :",
      names.groupBy("station").count().filter("count > 1").count())
show("Stations qui SE VIDENT (plus de départs que d'arrivées sur le mois)",
     flux.orderBy("flux_net").select("station", "departs", "arrivees", "flux_net"), 10)
show("Stations qui SE REMPLISSENT (plus d'arrivées que de départs)",
     flux.orderBy(F.desc("flux_net")).select("station", "departs", "arrivees", "flux_net"), 10)
save(flux.orderBy("flux_net"), "flux_net", 5000)

# Déséquilibre selon l'heure : le matin certaines stations se vident, le soir elles se remplissent
hourly = (trips.filter(F.col("start_station_id").isNotNull() & ~F.dayofweek("started_at").isin(1, 7))
          .withColumn("periode", F.when(F.col("start_hour").between(7, 9), "matin_7h_10h")
                                  .when(F.col("start_hour").between(16, 19), "soir_16h_20h"))
          .filter(F.col("periode").isNotNull())
          .groupBy("start_station_name").pivot("periode").count().fillna(0)
          .withColumn("ratio_matin_soir", F.round(F.col("matin_7h_10h") / (F.col("soir_16h_20h") + 1), 2)))
show("Stations résidentielles (beaucoup de départs le matin, peu le soir) - jours de semaine",
     hourly.filter("matin_7h_10h > 300").orderBy(F.desc("ratio_matin_soir")), 10)

print("\nExploration terminée.")
