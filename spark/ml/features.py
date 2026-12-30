"""Features du modèle : UNE seule fonction, utilisée à l'entraînement ET au scoring.

Une ligne = une station à un quart d'heure donné (l'instant t). On cherche son état à t + 30 min.

Règle anti-fuite : une feature n'utilise que des informations connues à l'instant t.
  - relevés de la station : quart d'heure courant et quarts d'heure PRÉCÉDENTS uniquement ;
  - météo : mesure de l'heure PRÉCÉDENTE (celle de l'heure en cours n'est pas encore complète) ;
  - profil historique : calculé sur les trajets de septembre, antérieurs à tous les relevés.
"""
# =====================================================================================
# EN SIMPLE : ce fichier fabrique les « indices » (features) que le modèle regarde pour
# deviner l'avenir. Exemple pour une station à 10 h 00 : « elle a 3 vélos, elle en a
# perdu 4 en 30 min, c'est l'heure de pointe, il ne pleut pas » -> le modèle en déduit
# qu'elle sera probablement vide à 10 h 30.
#
# Point clé : train.py (entraînement) et score.py (production) appellent la MÊME
# fonction build_features. Le modèle voit donc exactement les mêmes indices dans les
# deux cas : pas de mauvaise surprise en production.
# =====================================================================================
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.gold.transforms import weather_key

HORIZON_MIN = 30                          # on prédit l'état de la station 30 minutes plus tard
KEYS = ["station_id", "bucket_ts"]        # identifiant d'une ligne : quelle station, quel quart d'heure
# Les 23 indices donnés au modèle, rangés en 5 familles
FEATURES = [
    # état actuel
    # (vélos, places libres, vélos électriques, capacité, taux de remplissage, vide ?, pleine ?)
    "bikes_last", "docks_last", "ebikes_avg", "places", "fill_rate", "is_empty_i", "is_full_i",
    # dynamique récente
    # (moyenne du quart d'heure, moyenne sur 1 h, variation sur 15 et 30 min, historique dispo ?)
    "bikes_avg", "bikes_mean_1h", "delta_15", "delta_30", "has_history",
    # calendrier (heure en cercle : 23 h est proche de 0 h)
    "hour_sin", "hour_cos", "day_of_week", "is_weekend_i", "is_holiday_i",
    # météo de l'heure précédente
    "temperature_c", "precipitation_mm", "wind_kmh",
    # profil historique de la station pour l'heure visée
    # (combien de départs / d'arrivées il y a d'habitude à cette heure-là, et la différence)
    "prof_departures", "prof_arrivals", "prof_net_flow",
]


def station_profile(trips_hourly: DataFrame, dim_date: DataFrame) -> DataFrame:
    """Départs / arrivées moyens par station, type de jour et heure.

    Une heure sans trajet n'a pas de ligne dans le fait : on divise donc par le nombre de JOURS
    du calendrier, et non par le nombre de lignes (sinon les stations calmes sont surestimées).
    """
    # EN SIMPLE : « l'habitude » de chaque station. Exemple : en semaine à 8 h, la station X
    # voit en moyenne 12 départs et 3 arrivées. Calculé sur les 5 millions de trajets de septembre.
    # 1. on ajoute à chaque trajet « semaine ou week-end » (les habitudes sont très différentes)
    t = trips_hourly.join(F.broadcast(dim_date.select("date_key", "is_weekend")), "date_key")
    # 2. nombre de jours de semaine et de jours de week-end dans le mois (pour faire la moyenne)
    n_days = t.groupBy("is_weekend").agg(F.countDistinct("date_key").alias("n_days"))
    # 3. total des départs / arrivées par station, type de jour et heure, divisé par le nombre de jours
    return (t.groupBy("short_name", "is_weekend", "hour")
            .agg(F.sum("departures").alias("d"), F.sum("arrivals").alias("a"))
            .join(F.broadcast(n_days), "is_weekend")
            .select("short_name", "is_weekend", F.col("hour").alias("target_hour"),
                    (F.col("d") / F.col("n_days")).alias("prof_departures"),
                    (F.col("a") / F.col("n_days")).alias("prof_arrivals"),
                    # flux net > 0 : la station se remplit d'habitude ; < 0 : elle se vide
                    ((F.col("a") - F.col("d")) / F.col("n_days")).alias("prof_net_flow")))


def build_features(status: DataFrame, dim_station: DataFrame, dim_date: DataFrame,
                   weather: DataFrame, profile: DataFrame) -> DataFrame:
    # EN SIMPLE : on part des relevés par quart d'heure (table Gold) et on calcule, pour chaque
    # station et chaque quart d'heure, les 23 indices de la liste FEATURES.

    # 1. état actuel : on garde les stations en service, et on calcule le nombre de places
    #    (la capacité officielle si elle existe, sinon vélos + places libres)
    s = (status.filter("renting_all_bucket")                  # stations hors service exclues
         .withColumn("_sec", F.unix_timestamp("bucket_ts"))    # l'heure en secondes, pour les fenêtres
         .withColumn("places", F.coalesce(F.when(F.col("capacity") > 0, F.col("capacity")),
                                          F.col("bikes_last") + F.col("docks_last")).cast("double"))
         .filter("places > 0"))
    # fenêtres en TEMPS (secondes) et non en nombre de lignes : robuste aux trous de collecte
    # (une « fenêtre » = regarder les lignes voisines de la même station, triées dans le temps)
    by_station = Window.partitionBy("station_id").orderBy("_sec")

    def bikes_ago(seconds):
        # nombre de vélos qu'avait la station il y a « seconds » secondes (vide si pas de relevé)
        return F.max("bikes_last").over(by_station.rangeBetween(-seconds, -seconds))

    lag15, lag30 = bikes_ago(900), bikes_ago(1800)            # il y a 15 min et il y a 30 min
    # 2. dynamique récente et calendrier
    s = (s.withColumn("bikes_mean_1h", F.avg("bikes_avg").over(by_station.rangeBetween(-3600, 0)))  # moyenne sur 1 h
         .withColumn("has_history", (lag15.isNotNull() & lag30.isNotNull()).cast("int"))  # 1 si on a le passé
         # tendance : combien de vélos gagnés (+) ou perdus (-) en 15 min et en 30 min
         .withColumn("delta_15", F.coalesce(F.col("bikes_last") - lag15, F.lit(0)))
         .withColumn("delta_30", F.coalesce(F.col("bikes_last") - lag30, F.lit(0)))
         # vrai / faux transformés en 1 / 0 (le modèle ne lit que des nombres)
         .withColumn("is_empty_i", F.col("is_empty").cast("int"))
         .withColumn("is_full_i", F.col("is_full").cast("int"))
         # heure « en cercle » : avec sin et cos, 23 h 45 et 0 h 00 sont des valeurs proches
         # (si on donnait juste 23 et 0, le modèle les croirait très éloignées)
         .withColumn("_h", F.hour("bucket_local") + F.minute("bucket_local") / 60)
         .withColumn("hour_sin", F.sin(2 * F.pi() * F.col("_h") / 24))
         .withColumn("hour_cos", F.cos(2 * F.pi() * F.col("_h") / 24))
         # heure VISÉE (dans 30 min) : c'est elle qui sert à chercher le profil habituel
         .withColumn("target_hour", F.hour(F.col("bucket_local") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES")))
         # clé météo de l'heure PRÉCÉDENTE (anti-fuite : la météo de l'heure en cours n'est pas finie)
         .withColumn("_wkey", weather_key(F.col("bucket_local") - F.expr("INTERVAL 1 HOUR"))))

    # 3. on rassemble les autres tables : calendrier, météo, nom de la station, profil habituel
    #    (broadcast = petite table copiée sur chaque machine, pour une jointure rapide)
    cal = dim_date.select("date_key", "day_of_week", "is_weekend",
                          F.col("is_weekend").cast("int").alias("is_weekend_i"),
                          F.col("is_holiday").cast("int").alias("is_holiday_i"))
    w = weather.select(F.col("weather_key").alias("_wkey"), "temperature_c", "precipitation_mm", "wind_kmh")
    names = dim_station.filter("is_current AND station_id IS NOT NULL").select("station_id", "short_name")
    out = (s.join(F.broadcast(cal), "date_key").join(F.broadcast(w), "_wkey", "left")
           .join(F.broadcast(names), "station_id", "left")
           .join(F.broadcast(profile), ["short_name", "is_weekend", "target_hour"], "left")
           # station sans historique de trajets : on considère 0 départ et 0 arrivée habituels
           .fillna(0.0, ["prof_departures", "prof_arrivals", "prof_net_flow"]))
    # la météo manquante reste NULL : elle est remplacée par la moyenne d'ENTRAÎNEMENT (Imputer)
    # 4. on ne garde que les clés et les 23 indices, tous convertis en nombres décimaux
    return out.select(*KEYS, "station_sk", "bucket_local",
                      *[F.col(c).cast("double").alias(c) for c in FEATURES])


def add_labels(features: DataFrame, status: DataFrame) -> DataFrame:
    """Ajoute l'état RÉEL à t + 30 min. Les lignes sans relevé 30 min plus tard sont écartées."""
    # EN SIMPLE : pour apprendre, le modèle a besoin de « la bonne réponse » (l'étiquette).
    # Pour la ligne de 10 h 00, on va chercher le vrai relevé de 10 h 30 de la même station.
    # Astuce : on recule l'heure des relevés de 30 min, puis on les colle aux lignes de même heure.
    future = status.filter("renting_all_bucket").select(
        "station_id", (F.col("bucket_ts") - F.expr(f"INTERVAL {HORIZON_MIN} MINUTES")).alias("bucket_ts"),
        F.col("bikes_last").cast("double").alias("bikes_30"),          # vrai nombre de vélos à t+30
        F.col("is_empty").cast("double").alias("y_empty"), F.col("is_full").cast("double").alias("y_full"))
    return (features.join(future, KEYS)
            # y_delta = changement réel en 30 min (ce que prédit le modèle des vélos)
            .withColumn("y_delta", F.col("bikes_30") - F.col("bikes_last")))
