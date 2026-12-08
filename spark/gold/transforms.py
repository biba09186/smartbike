"""Calculs de la couche Gold (fonctions pures, testées dans spark/tests/test_gold.py).

Modèle en ÉTOILE :
                     dim_date (jour, férié, week-end)
                          |
  dim_station (SCD2) -- FAITS -- dim_time (quart d'heure, période de la journée)
                          |
                     dim_weather_hour (météo de l'heure)

  - fact_station_status_15min : état de chaque station par quart d'heure (vélos, places, vide/pleine)
  - fact_trips_hourly         : départs / arrivées de chaque station par heure

Fuseaux horaires (piège important) :
  - GBFS donne l'heure en UTC (vraie heure universelle) ;
  - les trajets et la météo sont en heure LOCALE de New York.
  => toutes les clés de date / heure de Gold sont en heure locale New York, pour qu'une
     « pointe de 8 h » soit bien 8 h à New York dans les deux faits.
"""
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

TZ = "America/New_York"
UNKNOWN_SK = -1      # clé de la ligne « station inconnue » (fait sans station correspondante)

# Jours fériés fédéraux US (le 4 juillet 2026 tombe un samedi => férié observé le vendredi 3).
HOLIDAYS = {
    "2026-01-01": "Nouvel an", "2026-01-19": "Martin Luther King Day", "2026-02-16": "Presidents Day",
    "2026-05-25": "Memorial Day", "2026-06-19": "Juneteenth", "2026-07-03": "Independence Day (observé)",
    "2026-09-07": "Labor Day", "2026-10-12": "Columbus Day", "2026-11-11": "Veterans Day",
    "2026-11-26": "Thanksgiving", "2026-12-25": "Noël",
    "2027-01-01": "Nouvel an", "2027-01-18": "Martin Luther King Day", "2027-02-15": "Presidents Day",
    "2027-05-31": "Memorial Day", "2027-06-18": "Juneteenth (observé)", "2027-07-05": "Independence Day (observé)",
    "2027-09-06": "Labor Day", "2027-10-11": "Columbus Day", "2027-11-11": "Veterans Day",
    "2027-11-25": "Thanksgiving", "2027-12-24": "Noël (observé)",
}
DAY_NAMES = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]


def date_key(ts_col) -> F.Column:
    return F.date_format(ts_col, "yyyyMMdd").cast("int")


def weather_key(ts_col) -> F.Column:
    return F.date_format(ts_col, "yyyyMMddHH").cast("long")


# ----------------------------------------------------------------------------- dimensions
def build_dim_date(spark: SparkSession, start="2026-01-01", end="2027-12-31") -> DataFrame:
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    rows = []
    for i in range((d1 - d0).days + 1):
        d = d0 + timedelta(days=i)
        hol = HOLIDAYS.get(d.isoformat())
        wd = d.weekday()
        day_type = "ferie" if hol else ("weekend" if wd >= 5 else "semaine")
        rows.append((int(d.strftime("%Y%m%d")), d, d.year, d.month, d.day, wd + 1, DAY_NAMES[wd],
                     wd >= 5, hol is not None, hol, day_type))
    schema = ("date_key int, date date, year int, month int, day int, day_of_week int, day_name string, "
              "is_weekend boolean, is_holiday boolean, holiday_name string, day_type string")
    return spark.createDataFrame(rows, schema)


def period_of(hour: int) -> str:
    if hour <= 6:
        return "nuit"
    if hour <= 9:
        return "pointe_matin"
    if hour <= 15:
        return "journee"
    if hour <= 19:
        return "pointe_soir"
    return "soiree"


def build_dim_time(spark: SparkSession) -> DataFrame:
    rows = [(h * 100 + m, h, m, f"{h:02d}:{m:02d}", period_of(h)) for h in range(24) for m in (0, 15, 30, 45)]
    return spark.createDataFrame(rows, "time_key int, hour int, minute int, label string, period string")


def build_dim_station(scd2: DataFrame) -> DataFrame:
    """Versions SCD2 de Silver + clé technique station_sk (une par version) + ligne « inconnue »."""
    versions = scd2.select(
        F.xxhash64("station_id", "valid_from").alias("station_sk"),
        "station_id", "short_name", "name", "capacity", "lat", "lon",
        F.coalesce("region", F.lit("Sans région")).alias("region"), "zone", "is_active",
        "valid_from", "valid_to", "is_current")
    unknown = versions.sparkSession.createDataFrame(
        [(UNKNOWN_SK, None, None, "Station inconnue", None, None, None, "Inconnue", None, None,
          None, None, True)], versions.schema)
    return versions.unionByName(unknown)


def rain_class(mm) -> F.Column:
    return (F.when(mm.isNull(), "inconnu").when(mm <= 0.5, "sec")
            .when(mm <= 4.0, "pluie_faible").otherwise("pluie_forte"))


def build_dim_weather_hour(weather: DataFrame) -> DataFrame:
    return weather.select(
        weather_key("observation_ts").alias("weather_key"), date_key("observation_ts").alias("date_key"),
        F.hour("observation_ts").alias("hour"), "temperature_c", "precipitation_mm", "rain_mm",
        "snowfall_cm", "wind_kmh", "humidity_pct", "weather_code", "is_rainy",
        rain_class(F.col("precipitation_mm")).alias("rain_class"),
        F.when(F.col("temperature_c") < 5, "froid").when(F.col("temperature_c") < 20, "doux")
         .otherwise("chaud").alias("temp_band"))


# ----------------------------------------------------------------------------- recherche de version SCD2
def attach_station_version(facts: DataFrame, dim: DataFrame, key: str, ts: str) -> DataFrame:
    """Ajoute station_sk / capacity / region de la version de la station VALABLE à l'instant `ts`.

    `key` = colonne commune aux faits et à la dimension (station_id pour GBFS, short_name pour les
    trajets). Une observation antérieure à la 1re version connue (le référentiel a été chargé
    APRÈS le début de la collecte) reçoit la 1re version : c'est la meilleure information
    disponible. Une observation sans station correspondante reçoit la station inconnue (-1).
    """
    w = Window.partitionBy(key).orderBy("valid_from")
    d = (dim.filter(F.col("station_sk") != UNKNOWN_SK)
         .withColumn("_first", F.row_number().over(w) == 1)
         .select(F.col(key).alias("_k"), "station_sk", "capacity", "region", "valid_from", "valid_to", "_first"))
    cond = ((F.col(key) == F.col("_k"))
            & ((F.col(ts) >= F.col("valid_from")) | F.col("_first"))
            & (F.col("valid_to").isNull() | (F.col(ts) < F.col("valid_to"))))
    out = facts.join(F.broadcast(d), cond, "left")
    return (out.withColumn("station_sk", F.coalesce("station_sk", F.lit(UNKNOWN_SK)))
               .drop("_k", "valid_from", "valid_to", "_first"))


# ----------------------------------------------------------------------------- faits
def status_15min(status: DataFrame, dim_station: DataFrame) -> DataFrame:
    """Silver station_status -> 1 ligne par station et par quart d'heure."""
    s = status.withColumn("bucket_ts", (F.floor(F.unix_timestamp("last_reported_ts") / 900) * 900)
                          .cast("timestamp"))
    agg = s.groupBy("station_id", "bucket_ts").agg(
        F.count("*").alias("nb_obs"),
        F.round(F.avg("num_bikes_available"), 2).alias("bikes_avg"),
        F.min("num_bikes_available").alias("bikes_min"),
        F.max("num_bikes_available").alias("bikes_max"),
        F.round(F.avg("num_ebikes_available"), 2).alias("ebikes_avg"),
        F.round(F.avg("num_docks_available"), 2).alias("docks_avg"),
        F.max_by("num_bikes_available", "last_reported_ts").alias("bikes_last"),
        F.max_by("num_docks_available", "last_reported_ts").alias("docks_last"),
        F.round(F.avg((F.col("num_bikes_available") == 0).cast("int")), 3).alias("share_obs_empty"),
        F.round(F.avg((F.col("num_docks_available") == 0).cast("int")), 3).alias("share_obs_full"),
        F.min(F.col("is_renting").cast("int")).cast("boolean").alias("renting_all_bucket"),
    )
    local = F.from_utc_timestamp("bucket_ts", TZ)
    agg = (agg.withColumn("bucket_local", local)
              .withColumn("date_key", date_key("bucket_local"))
              .withColumn("time_key", F.hour("bucket_local") * 100 + F.minute("bucket_local"))
              .withColumn("weather_key", weather_key("bucket_local"))
              .withColumn("event_date", F.to_date("bucket_ts")))        # partition = date UTC (comme Silver)
    out = attach_station_version(agg, dim_station, "station_id", "bucket_ts")
    total = F.col("bikes_last") + F.col("docks_last")
    denom = F.when(F.col("capacity") > 0, F.col("capacity")).when(total > 0, total)
    return (out.withColumn("fill_rate", F.round(F.least(F.lit(1.0), F.col("bikes_last") / denom), 3))
               .withColumn("is_empty", F.col("bikes_last") == 0)
               .withColumn("is_full", F.col("docks_last") == 0)
               .select("station_sk", "station_id", "date_key", "time_key", "weather_key", "bucket_ts",
                       "bucket_local", "nb_obs", "bikes_avg", "bikes_min", "bikes_max", "ebikes_avg",
                       "docks_avg", "bikes_last", "docks_last", "capacity", "fill_rate", "is_empty",
                       "is_full", "share_obs_empty", "share_obs_full", "renting_all_bucket", "event_date"))


def trips_hourly(trips: DataFrame, dim_station: DataFrame) -> DataFrame:
    """Silver trips -> départs et arrivées de chaque station par heure (heure locale NY)."""
    dep = (trips.filter(F.col("start_station_id").isNotNull())
           .groupBy(F.col("start_station_id").alias("short_name"),
                    F.date_trunc("hour", "started_at").alias("hour_ts"))
           .agg(F.count("*").alias("departures"),
                F.sum((F.col("member_casual") == "member").cast("int")).alias("member_departures"),
                F.sum((F.col("rideable_type") == "electric_bike").cast("int")).alias("ebike_departures"),
                F.round(F.avg("duration_min"), 2).alias("avg_duration_min")))
    arr = (trips.filter(F.col("end_station_id").isNotNull())
           .groupBy(F.col("end_station_id").alias("short_name"),
                    F.date_trunc("hour", "ended_at").alias("hour_ts"))
           .agg(F.count("*").alias("arrivals")))
    f = (dep.join(arr, ["short_name", "hour_ts"], "full")
         .fillna(0, ["departures", "arrivals", "member_departures", "ebike_departures"])
         .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
         .withColumn("date_key", date_key("hour_ts"))
         .withColumn("hour", F.hour("hour_ts"))
         .withColumn("weather_key", weather_key("hour_ts"))
         .withColumn("event_date", F.to_date("hour_ts")))
    out = attach_station_version(f, dim_station, "short_name", "hour_ts")
    return out.select("station_sk", "short_name", "date_key", "hour", "weather_key", "hour_ts",
                      "departures", "arrivals", "net_flow", "member_departures", "ebike_departures",
                      "avg_duration_min", "event_date")
