"""Transformations Bronze -> Silver pour la météo horaire (Open-Meteo)."""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

PAYLOAD_SCHEMA = T.StructType([
    T.StructField("observation_time", T.StringType()),   # heure locale New York, ex. 2026-09-27T14:00
    T.StructField("timezone", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("api", T.StringType()),
    T.StructField("fetched_at", T.StringType()),
    T.StructField("temperature_2m", T.DoubleType()),
    T.StructField("precipitation", T.DoubleType()),
    T.StructField("rain", T.DoubleType()),
    T.StructField("snowfall", T.DoubleType()),
    T.StructField("wind_speed_10m", T.DoubleType()),
    T.StructField("relative_humidity_2m", T.DoubleType()),
    T.StructField("weather_code", T.IntegerType()),
])

DEDUP_KEY = ["observation_ts"]

SILVER_COLUMNS = [
    "observation_ts", "event_date", "hour",
    "temperature_c", "precipitation_mm", "rain_mm", "snowfall_cm", "wind_kmh", "humidity_pct",
    "weather_code", "is_rainy", "api", "fetched_ts",
    "source", "ingestion_ts", "kafka_partition", "kafka_offset",
]

# Seuil « il pleut » : plus de 0,5 mm dans l'heure (pluie fine négligeable en dessous)
RAIN_THRESHOLD_MM = 0.5


def parse_weather(bronze: DataFrame) -> DataFrame:
    p = F.from_json("payload", PAYLOAD_SCHEMA)
    return (
        bronze.withColumn("_json_ok", F.get_json_object("payload", "$").isNotNull())
        .withColumn("p", p)
        .select(
            "*",
            # Heure locale de New York, stockée sans fuseau (même convention que les trajets)
            F.to_timestamp("p.observation_time", "yyyy-MM-dd'T'HH:mm").alias("observation_ts"),
            F.col("p.temperature_2m").alias("temperature_c"),
            F.col("p.precipitation").alias("precipitation_mm"),
            F.col("p.rain").alias("rain_mm"),
            F.col("p.snowfall").alias("snowfall_cm"),
            F.col("p.wind_speed_10m").alias("wind_kmh"),
            F.col("p.relative_humidity_2m").alias("humidity_pct"),
            F.col("p.weather_code").alias("weather_code"),
            F.col("p.api").alias("api"),
            F.to_timestamp("p.fetched_at").alias("fetched_ts"),
        )
        .drop("p")
        .withColumn("event_date", F.to_date("observation_ts"))
        .withColumn("hour", F.hour("observation_ts"))
        .withColumn("is_rainy", F.col("precipitation_mm") > RAIN_THRESHOLD_MM)
    )


def weather_rules() -> list[tuple[str, Column]]:
    """Bornes physiques plausibles pour New York (valeurs hors bornes = capteur ou API en erreur)."""
    return [
        ("json_invalide", F.col("_json_ok")),
        ("heure_invalide", F.col("observation_ts").isNotNull()),
        ("temperature_hors_bornes", F.col("temperature_c").between(-35, 45)),
        ("precipitation_hors_bornes", F.col("precipitation_mm").between(0, 150)),
        ("vent_hors_bornes", F.col("wind_kmh").between(0, 250)),
    ]
