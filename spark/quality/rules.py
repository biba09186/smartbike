"""Règles de qualité ligne à ligne (appliquées à l'entrée de Silver).

Chaque règle = (nom, condition que doit RESPECTER une ligne valide).
Une ligne qui viole au moins une règle part en QUARANTAINE avec la liste des règles violées.

Les conditions sont protégées par coalesce(..., False) : une valeur NULL fait échouer la règle
(sinon, en SQL, NULL ne serait ni vrai ni faux et la ligne passerait entre les mailles).
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Date de lancement de Citi Bike : tout horodatage antérieur est incohérent
CITIBIKE_START = "2013-05-27"
# Tolérance pour une horloge de station légèrement en avance sur notre horloge
FUTURE_TOLERANCE = "INTERVAL 5 MINUTES"


def station_status_rules() -> list[tuple[str, Column]]:
    return [
        ("json_invalide", F.col("_json_ok")),
        ("station_id_manquant", F.col("station_id").isNotNull() & (F.length("station_id") > 0)),
        ("last_reported_manquant", F.col("last_reported_ts").isNotNull()),
        ("last_reported_avant_2013", F.col("last_reported_ts") >= F.lit(CITIBIKE_START).cast("timestamp")),
        ("last_reported_dans_le_futur",
         F.col("last_reported_ts") <= F.col("observed_ts") + F.expr(FUTURE_TOLERANCE)),
        ("velos_negatif_ou_manquant", F.col("num_bikes_available") >= 0),
        ("bornes_negatif_ou_manquant", F.col("num_docks_available") >= 0),
        ("indicateurs_invalides",
         F.col("is_installed").isin(True, False) & F.col("is_renting").isin(True, False)),
        # NB : la règle « vélos <= capacité » sera ajoutée en J3, quand la capacité
        # arrivera du référentiel PostgreSQL (CDC Debezium).
    ]


def apply_rules(df: DataFrame, rules: list[tuple[str, Column]]) -> DataFrame:
    """Ajoute la colonne `rejection_reasons` (tableau vide si la ligne est valide).

    La 1re règle est BLOQUANTE (ex. JSON invalide) : si elle échoue, c'est la seule raison
    retenue, car toutes les autres échoueraient mécaniquement et noieraient le rapport.
    """
    (first_name, first_cond), others = rules[0], rules[1:]
    checks = [F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in others]
    return df.withColumn(
        "rejection_reasons",
        F.when(~F.coalesce(first_cond, F.lit(False)), F.array(F.lit(first_name)))
         .otherwise(F.array_compact(F.array(*checks))))


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = df.filter(F.size("rejection_reasons") == 0).drop("rejection_reasons")
    invalid = df.filter(F.size("rejection_reasons") > 0)
    return valid, invalid
