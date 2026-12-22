"""RGPD : pseudonymisation et minimisation des abonnés, appliquées DÈS l'arrivée dans le lakehouse.

Ce que devient chaque colonne de referentiel.subscribers :

  | colonne source            | catégorie              | dans le lakehouse                                  |
  |---------------------------|------------------------|----------------------------------------------------|
  | subscriber_id             | identifiant            | subscriber_key = SHA-256(secret | id) (pseudonyme) |
  | first_name, last_name     | identifiant direct     | SUPPRIMÉ                                           |
  | email, phone              | identifiant direct     | SUPPRIMÉ                                           |
  | birth_year                | quasi-identifiant      | age_band : tranche d'âge (25-34…)                  |
  | home_lat, home_lon        | quasi-identifiant      | home_zone : carreau de ~5 km (0,05°)               |
  | signup_date               | quasi-identifiant      | signup_month : mois d'inscription                  |
  | plan, consent_marketing   | donnée utile           | conservées                                         |

Le secret (RGPD_SECRET, dans .env) empêche de retrouver un abonné en hachant tous les identifiants
possibles. Sans lui, le pseudonyme ne peut pas être relié à une personne ; avec lui (procédure
d'effacement), on retrouve les lignes d'un abonné sans jamais stocker son identifiant en clair.
Les données pseudonymisées restent des données personnelles au sens du RGPD : le droit à
l'effacement s'y applique (voir spark/rgpd/erase.py).
"""
import hashlib
import os

from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql import types as T

TOPIC = "pg.referentiel.subscribers"
ZONE_STEP = 0.05                      # degrés ; ~5,5 km nord-sud à New York
AGE_BANDS = [(18, "<18"), (25, "18-24"), (35, "25-34"), (45, "35-44"), (55, "45-54"), (65, "55-64")]

RAW_ROW = T.StructType([
    T.StructField("subscriber_id", T.StringType()), T.StructField("birth_year", T.IntegerType()),
    T.StructField("home_lat", T.DoubleType()), T.StructField("home_lon", T.DoubleType()),
    T.StructField("plan", T.StringType()), T.StructField("consent_marketing", T.BooleanType()),
    T.StructField("signup_date", T.IntegerType()),          # Debezium : jours depuis le 1/1/1970
    T.StructField("updated_at", T.StringType()),
])   # first_name, last_name, email, phone : volontairement ABSENTS du schéma -> jamais lus
RAW_ENVELOPE = T.StructType([
    T.StructField("before", RAW_ROW), T.StructField("after", RAW_ROW), T.StructField("op", T.StringType()),
    T.StructField("source", T.StructType([T.StructField("ts_ms", T.LongType())])),
    T.StructField("ts_ms", T.LongType()),
])

SAFE_ROW = T.StructType([
    T.StructField("subscriber_key", T.StringType()), T.StructField("age_band", T.StringType()),
    T.StructField("home_zone", T.StringType()), T.StructField("plan", T.StringType()),
    T.StructField("consent_marketing", T.BooleanType()), T.StructField("signup_month", T.StringType()),
    T.StructField("updated_at", T.StringType()),
])
SAFE_ENVELOPE = T.StructType([
    T.StructField("before", SAFE_ROW), T.StructField("after", SAFE_ROW), T.StructField("op", T.StringType()),
    T.StructField("source", T.StructType([T.StructField("ts_ms", T.LongType())])),
    T.StructField("ts_ms", T.LongType()),
])


def secret() -> str:
    s = os.getenv("RGPD_SECRET", "")
    if len(s) < 16:
        raise RuntimeError("RGPD_SECRET manquant ou trop court (16 caractères minimum) : ajoutez-le dans .env")
    return s


def pseudonym_py(subscriber_id: str, key: str) -> str:
    """Même calcul qu'en Spark, pour les outils Python (procédure d'effacement)."""
    return hashlib.sha256(f"{key}|{subscriber_id}".encode()).hexdigest()


def pseudonym(col: Column, key: str) -> Column:
    return F.when(col.isNotNull(), F.sha2(F.concat(F.lit(key + "|"), col), 256))


def age_band(birth_year: Column, at_ts_ms: Column) -> Column:
    age = F.year(F.timestamp_millis(at_ts_ms)) - birth_year
    expr = F.when(birth_year.isNull(), F.lit(None))
    for limit, label in AGE_BANDS:
        expr = expr.when(age < limit, F.lit(label))
    return expr.otherwise(F.lit("65+"))


def home_zone(lat: Column, lon: Column) -> Column:
    cell = lambda c: F.format_number(F.floor(c / ZONE_STEP) * ZONE_STEP, 2)
    return F.when(lat.isNotNull() & lon.isNotNull(), F.concat(cell(lat), F.lit(";"), cell(lon)))


def _safe_row(row: Column, at_ts_ms: Column, key: str) -> Column:
    return F.when(row.isNotNull(), F.struct(
        pseudonym(row["subscriber_id"], key).alias("subscriber_key"),
        age_band(row["birth_year"], at_ts_ms).alias("age_band"),
        home_zone(row["home_lat"], row["home_lon"]).alias("home_zone"),
        row["plan"].alias("plan"),
        row["consent_marketing"].alias("consent_marketing"),
        F.date_format(F.date_from_unix_date(row["signup_date"]), "yyyy-MM").alias("signup_month"),
        row["updated_at"].alias("updated_at"),
    ))


def mask_payload(payload: Column, key: str) -> Column:
    """Message Debezium brut -> même enveloppe, mais seulement avec les champs minimisés."""
    e = F.from_json(payload, RAW_ENVELOPE)
    at = F.coalesce(e["source"]["ts_ms"], e["ts_ms"])
    return F.to_json(F.struct(
        _safe_row(e["before"], at, key).alias("before"),
        _safe_row(e["after"], at, key).alias("after"),
        e["op"].alias("op"),
        F.struct(e["source"]["ts_ms"].alias("ts_ms")).alias("source"),
        e["ts_ms"].alias("ts_ms"),
    ))


def mask_key(kafka_key: Column, key: str) -> Column:
    sid = F.get_json_object(kafka_key, "$.subscriber_id")
    return F.to_json(F.struct(pseudonym(sid, key).alias("subscriber_key")))


def protect(df, key: str):
    """Applique la pseudonymisation aux seules lignes du topic des abonnés (Bronze)."""
    is_sub = F.col("topic") == TOPIC
    return (df.withColumn("payload", F.when(is_sub, mask_payload(F.col("payload"), key)).otherwise(F.col("payload")))
              .withColumn("kafka_key", F.when(is_sub, mask_key(F.col("kafka_key"), key)).otherwise(F.col("kafka_key"))))
