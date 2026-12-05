"""Tests des transformations Bronze -> Silver (station_status) et des règles qualité."""
import json
from datetime import datetime, timezone

from spark.quality.rules import apply_rules, split_valid_invalid, station_status_rules
from spark.silver.station_status_transform import SILVER_COLUMNS, dedup_in_batch, parse_station_status

REF = datetime(2026, 12, 4, 12, 0, 0, tzinfo=timezone.utc)
NOW = int(REF.timestamp())            # horodatage de référence (secondes)
FETCHED = REF.isoformat()             # heure d'observation = NOW


def msg(offset, **overrides):
    """Un message GBFS valide, modifiable champ par champ."""
    p = {"station_id": "S1", "num_bikes_available": 5, "num_ebikes_available": 1,
         "num_bikes_disabled": 0, "num_docks_available": 10, "num_docks_disabled": 0,
         "is_installed": 1, "is_renting": 1, "is_returning": 1,
         "last_reported": NOW - 60, "feed_last_updated": NOW, "fetched_at": FETCHED}
    p.update(overrides)
    return json.dumps(p), offset


def bronze_df(spark, rows):
    """rows = [(payload_text, offset)] -> DataFrame au format Bronze."""
    ts = datetime(2026, 12, 4, 12, 0, 0)
    data = [(None, payload, "station_status", 0, off, ts, ts, "gbfs") for payload, off in rows]
    schema = ("kafka_key string, payload string, topic string, kafka_partition int, "
              "kafka_offset long, kafka_ts timestamp, ingestion_ts timestamp, source string")
    return spark.createDataFrame(data, schema)


def run(spark, rows):
    checked = apply_rules(parse_station_status(bronze_df(spark, rows)), station_status_rules())
    valid, invalid = split_valid_invalid(checked)
    return valid, invalid


def reasons_of(invalid):
    return {r.kafka_offset: set(r.rejection_reasons) for r in invalid.collect()}


def test_message_valide_est_type_correctement(spark):
    valid, invalid = run(spark, [msg(0)])
    assert invalid.count() == 0
    row = valid.select(*SILVER_COLUMNS).first()
    assert row.station_id == "S1"
    assert row.num_bikes_available == 5
    assert row.is_renting is True
    assert row.last_reported_ts == datetime.utcfromtimestamp(NOW - 60)
    assert str(row.event_date) == "2026-12-04"


def test_chaque_anomalie_part_en_quarantaine_avec_sa_raison(spark):
    rows = [
        msg(0),                                         # valide
        ("ceci n'est pas du json", 1),                  # JSON invalide
        msg(2, station_id=None),                        # identifiant manquant
        msg(3, num_bikes_available=-3),                 # vélos négatifs
        msg(4, last_reported=86400),                    # 1970 (cas réel observé dans GBFS)
        msg(5, last_reported=NOW + 3600),               # 1 h dans le futur
        msg(6, num_docks_available=None),               # bornes manquantes
        msg(7, is_renting=7),                           # indicateur hors {0,1}
    ]
    valid, invalid = run(spark, rows)
    assert valid.count() == 1
    r = reasons_of(invalid)
    assert r[1] == {"json_invalide"}          # règle bloquante : seule raison retenue
    assert "station_id_manquant" in r[2]
    assert r[3] == {"velos_negatif_ou_manquant"}
    assert r[4] == {"last_reported_avant_2013"}
    assert r[5] == {"last_reported_dans_le_futur"}
    assert r[6] == {"bornes_negatif_ou_manquant"}
    assert r[7] == {"indicateurs_invalides"}


def test_aucune_ligne_perdue(spark):
    """Valides + quarantaine = entrée : rien ne disparaît silencieusement."""
    rows = [msg(i, num_bikes_available=(i % 3) - 1) for i in range(30)]
    valid, invalid = run(spark, rows)
    assert valid.count() + invalid.count() == 30


def test_doublons_elimines_dans_le_batch(spark):
    rows = [
        msg(0), msg(1), msg(2),                                  # même station, même last_reported x3
        msg(3, last_reported=NOW - 120),                         # nouvelle mesure de S1
        msg(4, station_id="S2"),                                 # autre station
    ]
    valid, _ = run(spark, rows)
    deduped = dedup_in_batch(valid)
    assert deduped.count() == 3
    # on garde la première occurrence (plus petit offset)
    kept = {(r.station_id, r.kafka_offset) for r in deduped.collect()}
    assert ("S1", 0) in kept
