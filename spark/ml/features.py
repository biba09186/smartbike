"""Features du modèle : UNE seule fonction, utilisée à l'entraînement ET au scoring.

Une ligne = une station à un quart d'heure donné (l'instant t). On cherche son état à t + 30 min.

Règle anti-fuite : une feature n'utilise que des informations connues à l'instant t.
  - relevés de la station : quart d'heure courant et quarts d'heure PRÉCÉDENTS uniquement ;
  - météo : mesure de l'heure PRÉCÉDENTE (celle de l'heure en cours n'est pas encore complète) ;
  - profil historique : calculé sur les trajets de septembre, antérieurs à tous les relevés.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.gold.transforms import weather_key

HORIZON_MIN = 30
KEYS = ["station_id", "bucket_ts"]
FEATURES = [
    # état actuel
    "bikes_last", "docks_last", "ebikes_avg", "places", "fill_rate", "is_empty_i", "is_full_i",
    # dynamique récente
    "bikes_avg", "bikes_mean_1h", "delta_15", "delta_30", "has_history",
    # calendrier (heure en cercle : 23 h est proche de 0 h)
    "hour_sin", "hour_cos", "day_of_week", "is_weekend_i", "is_holiday_i",
    # météo de l'heure précédente
    "temperature_c", "precipitation_mm", "wind_kmh",
    # profil historique de la station pour l'heure visée
    "prof_departures", "prof_arrivals", "prof_net_flow",
]


def station_profile(trips_hourly: DataFrame, dim_date: DataFrame) -> DataFrame:
    """Départs / arrivées moyens par station, type de jour et heure.

    Une heure sans trajet n'a pas de ligne dans le fait : on divise donc par le nombre de JOURS
    du calendrier, et non par le nombre de lignes (sinon les stations calmes sont surestimées).
    """
    t = trips_hourly.join(F.broadcast(dim_date.select("date_key", "is_weekend")), "date_key")
    n_days = t.groupBy("is_weekend").agg(F.countDistinct("date_key").alias("n_days"))
    return (t.groupBy("short_name", "is_weekend", "hour")
            .agg(F.sum("departures").alias("d"), F.sum("arrivals").alias("a"))
            .join(F.broadcast(n_days), "is_weekend")
            .select("short_name", "is_weekend", F.col("hour").alias("target_hour"),
                    (F.col("d") / F.col("n_days")).alias("prof_departures"),
                    (F.col("a") / F.col("n_days")).alias("prof_arrivals"),
                    ((F.col("a") - F.col("d")) / F.col("n_days")).alias("prof_net_flow")))


def build_features(status: DataFrame, dim_station: DataFrame, dim_date: DataFrame,
                   weather: DataFrame, profile: DataFrame) -> DataFrame:
    s = (status.filter("renting_all_bucket")                  # stations hors service exclues
         .withColumn("_sec", F.unix_timestamp("bucket_ts"))
         .withColumn("places", F.coalesce(F.when(F.col("capacity") > 0, F.col("capacity")),
                                          F.col("bikes_last") + F.col("docks_last")).cast("double"))
         .filter("places > 0"))
    # fenêtres en TEMPS (secondes) et non en nombre de lignes : robuste aux trous de collecte
    by_station = Window.partitionBy("station_id").orderBy("_sec")

    def bikes_ago(seconds):
        return F.max("bikes_last").over(by_station.rangeBetween(-seconds, -seconds))

    lag15, lag30 = bikes_ago(900), bikes_ago(1800)
    s = (s.withColumn("bikes_mean_1h", F.avg("bikes_avg").over(by_station.rangeBetween(-3600, 0)))
         .withColumn("has_history", (lag15.isNotNull() & lag30.isNotNull()).cast("int"))
         .withColumn("delta_15", F.coalesce(F.col("bikes_last") - lag15, F.lit(0)))
         .withColumn("delta_30", F.coalesce(F.col("bikes_last") - lag30, F.lit(0)))
         .withColumn("is_empty_i", F.col("is_empty").cast("int"))
         .withColumn("is_full_i", F.col("is_full").cast("int"))
         .withColumn("_h", F.hour("bucket_local") + F.minute("bucket_local") / 60)
         .withColumn("hour_sin", F.sin(2 * F.pi() * F.col("_h") / 24))
         .withColumn("hour_cos", F.cos(2 * F.pi() * F.col("_h") / 24))
         .withColumn("target_hour", F.hour(F.col("bucket_local") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES")))
         .withColumn("_wkey", weather_key(F.col("bucket_local") - F.expr("INTERVAL 1 HOUR"))))

    cal = dim_date.select("date_key", "day_of_week", "is_weekend",
                          F.col("is_weekend").cast("int").alias("is_weekend_i"),
                          F.col("is_holiday").cast("int").alias("is_holiday_i"))
    w = weather.select(F.col("weather_key").alias("_wkey"), "temperature_c", "precipitation_mm", "wind_kmh")
    names = dim_station.filter("is_current AND station_id IS NOT NULL").select("station_id", "short_name")
    out = (s.join(F.broadcast(cal), "date_key").join(F.broadcast(w), "_wkey", "left")
           .join(F.broadcast(names), "station_id", "left")
           .join(F.broadcast(profile), ["short_name", "is_weekend", "target_hour"], "left")
           .fillna(0.0, ["prof_departures", "prof_arrivals", "prof_net_flow"]))
    # la météo manquante reste NULL : elle est remplacée par la moyenne d'ENTRAÎNEMENT (Imputer)
    return out.select(*KEYS, "station_sk", "bucket_local",
                      *[F.col(c).cast("double").alias(c) for c in FEATURES])


def add_labels(features: DataFrame, status: DataFrame) -> DataFrame:
    """Ajoute l'état RÉEL à t + 30 min. Les lignes sans relevé 30 min plus tard sont écartées."""
    future = status.filter("renting_all_bucket").select(
        "station_id", (F.col("bucket_ts") - F.expr(f"INTERVAL {HORIZON_MIN} MINUTES")).alias("bucket_ts"),
        F.col("bikes_last").cast("double").alias("bikes_30"),
        F.col("is_empty").cast("double").alias("y_empty"), F.col("is_full").cast("double").alias("y_full"))
    return (features.join(future, KEYS)
            .withColumn("y_delta", F.col("bikes_30") - F.col("bikes_last")))
