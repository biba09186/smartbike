"""Transformations Bronze -> Silver pour station_status (fonctions pures, testables sans MinIO)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Schéma attendu d'un message GBFS station_status (+ champs ajoutés par notre producteur)
PAYLOAD_SCHEMA = T.StructType([
    T.StructField("station_id", T.StringType()),
    T.StructField("num_bikes_available", T.IntegerType()),
    T.StructField("num_ebikes_available", T.IntegerType()),
    T.StructField("num_bikes_disabled", T.IntegerType()),
    T.StructField("num_docks_available", T.IntegerType()),
    T.StructField("num_docks_disabled", T.IntegerType()),
    T.StructField("is_installed", T.IntegerType()),
    T.StructField("is_renting", T.IntegerType()),
    T.StructField("is_returning", T.IntegerType()),
    T.StructField("last_reported", T.LongType()),
    T.StructField("feed_last_updated", T.LongType()),
    T.StructField("fetched_at", T.StringType()),
])

DEDUP_KEY = ["station_id", "last_reported_ts"]

SILVER_COLUMNS = [
    "station_id", "last_reported_ts", "event_date",
    "num_bikes_available", "num_ebikes_available", "num_bikes_disabled",
    "num_docks_available", "num_docks_disabled",
    "is_installed", "is_renting", "is_returning",
    "observed_ts", "feed_last_updated_ts",
    "source", "ingestion_ts", "kafka_partition", "kafka_offset",
]


def _to_bool(c: str):
    return F.when(F.col(c) == 1, True).when(F.col(c) == 0, False)


def parse_station_status(bronze: DataFrame) -> DataFrame:
    """JSON texte -> colonnes typées. Ne filtre rien : le filtrage est fait par les règles qualité."""
    p = F.from_json("payload", PAYLOAD_SCHEMA)
    return (
        bronze
        # get_json_object(..., '$') renvoie NULL si le texte n'est pas du JSON valide
        .withColumn("_json_ok", F.get_json_object("payload", "$").isNotNull())
        .withColumn("p", p)
        .select(
            "*",
            F.col("p.station_id").alias("station_id"),
            F.timestamp_seconds("p.last_reported").alias("last_reported_ts"),
            F.col("p.num_bikes_available").alias("num_bikes_available"),
            F.col("p.num_ebikes_available").alias("num_ebikes_available"),
            F.col("p.num_bikes_disabled").alias("num_bikes_disabled"),
            F.col("p.num_docks_available").alias("num_docks_available"),
            F.col("p.num_docks_disabled").alias("num_docks_disabled"),
            F.col("p.is_installed").alias("_is_installed"),
            F.col("p.is_renting").alias("_is_renting"),
            F.col("p.is_returning").alias("_is_returning"),
            F.to_timestamp("p.fetched_at").alias("observed_ts"),
            F.timestamp_seconds("p.feed_last_updated").alias("feed_last_updated_ts"),
        )
        .withColumn("is_installed", _to_bool("_is_installed"))
        .withColumn("is_renting", _to_bool("_is_renting"))
        .withColumn("is_returning", _to_bool("_is_returning"))
        .withColumn("observed_ts", F.coalesce("observed_ts", "kafka_ts"))
        .withColumn("event_date", F.to_date("last_reported_ts"))
        .drop("p", "_is_installed", "_is_renting", "_is_returning")
    )


def dedup_in_batch(df: DataFrame) -> DataFrame:
    """Une seule ligne par (station, last_reported) dans le micro-batch : on garde la 1re observée."""
    from spark.silver.silver_job import dedup
    return dedup(df, DEDUP_KEY, ["observed_ts", "kafka_partition", "kafka_offset"])
