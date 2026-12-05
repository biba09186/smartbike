"""Transformations Bronze -> Silver pour les trajets Citi Bike (fonctions pures, testables)."""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

TEXT_FIELDS = ["ride_id", "rideable_type", "started_at", "ended_at",
               "start_station_name", "start_station_id", "end_station_name", "end_station_id",
               "start_lat", "start_lng", "end_lat", "end_lng", "member_casual", "source_file"]
PAYLOAD_SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in TEXT_FIELDS])

DEDUP_KEY = ["ride_id"]

SILVER_COLUMNS = [
    "ride_id", "rideable_type", "member_casual",
    "started_at", "ended_at", "duration_min", "event_date", "start_hour",
    "start_station_id", "start_station_name", "end_station_id", "end_station_name",
    "start_lat", "start_lng", "end_lat", "end_lng",
    "source_file", "source", "ingestion_ts", "kafka_partition", "kafka_offset",
]

# Boîte englobante large de la zone Citi Bike (New York + Jersey City)
LAT_MIN, LAT_MAX, LNG_MIN, LNG_MAX = 40.45, 41.0, -74.30, -73.65


def _blank_to_null(c: str) -> Column:
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def normalize_station_id(c: Column) -> Column:
    """Constat sur sept. 2026 : 70 stations ont un identifiant écrit de 2 façons, ex. "5980.10"
    et "5980.1" (le zéro final perdu, comme si l'identifiant avait été traité comme un nombre).
    Les identifiants Citi Bike ont 2 décimales : on rajoute le zéro manquant."""
    return F.when(c.rlike(r"^[0-9]+\.[0-9]$"), F.concat(c, F.lit("0"))).otherwise(c)


def parse_trips(bronze: DataFrame) -> DataFrame:
    p = F.from_json("payload", PAYLOAD_SCHEMA)
    df = bronze.withColumn("_json_ok", F.get_json_object("payload", "$").isNotNull()).withColumn("p", p)
    for f in TEXT_FIELDS:
        df = df.withColumn(f, F.col(f"p.{f}"))
    for f in ["ride_id", "rideable_type", "member_casual", "start_station_id", "start_station_name",
              "end_station_id", "end_station_name"]:
        df = df.withColumn(f, _blank_to_null(f))
    for f in ["start_station_id", "end_station_id"]:
        df = df.withColumn(f, normalize_station_id(F.col(f)))
    return (
        df.drop("p")
        .withColumn("started_at", F.to_timestamp("started_at"))
        .withColumn("ended_at", F.to_timestamp("ended_at"))
        .withColumn("duration_min",
                    F.round((F.col("ended_at").cast("double") - F.col("started_at").cast("double")) / 60, 2))
        .withColumn("event_date", F.to_date("started_at"))
        .withColumn("start_hour", F.hour("started_at"))
        .withColumn("start_lat", F.col("start_lat").cast("double"))
        .withColumn("start_lng", F.col("start_lng").cast("double"))
        .withColumn("end_lat", F.col("end_lat").cast("double"))
        .withColumn("end_lng", F.col("end_lng").cast("double"))
    )


def _in_bbox(lat: str, lng: str) -> Column:
    return F.col(lat).between(LAT_MIN, LAT_MAX) & F.col(lng).between(LNG_MIN, LNG_MAX)


def trips_rules() -> list[tuple[str, Column]]:
    """1re règle bloquante. Remarque : un trajet SANS station (vélo électrique garé hors borne)
    n'est pas une erreur : il reste en Silver ; la couche Gold filtrera selon le besoin."""
    return [
        ("json_invalide", F.col("_json_ok")),
        ("ride_id_manquant", F.col("ride_id").isNotNull()),
        ("date_depart_invalide", F.col("started_at").isNotNull()),
        ("date_arrivee_invalide", F.col("ended_at").isNotNull()),
        ("arrivee_avant_depart", F.col("ended_at") >= F.col("started_at")),
        ("duree_superieure_24h", F.col("duration_min") <= 24 * 60),
        ("type_usager_invalide", F.col("member_casual").isin("member", "casual")),
        # Constat sur sept. 2026 : ~0,06 % des trajets (vélos électriques) n'ont NI station NI GPS
        # de départ -> inutilisables pour l'analyse par station.
        ("depart_position_manquante", F.col("start_lat").isNotNull() & F.col("start_lng").isNotNull()),
        ("depart_hors_zone", F.col("start_lat").isNull() | _in_bbox("start_lat", "start_lng")),
        # arrivée : coordonnées parfois absentes (vélo non restitué) -> tolérées si NULL
        ("arrivee_hors_zone", F.col("end_lat").isNull() | _in_bbox("end_lat", "end_lng")),
    ]
