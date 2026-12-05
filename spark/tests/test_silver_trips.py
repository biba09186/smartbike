"""Tests des transformations et règles qualité des trajets."""
import json
from datetime import datetime

from spark.quality.rules import apply_rules, split_valid_invalid
from spark.silver.silver_job import dedup
from spark.silver.trips_transform import DEDUP_KEY, SILVER_COLUMNS, parse_trips, trips_rules


def trip(offset, **kw):
    d = {"ride_id": "R1", "rideable_type": "classic_bike",
         "started_at": "2026-09-08 08:11:36.020", "ended_at": "2026-09-08 08:28:50.409",
         "start_station_name": "W 52 St & 11 Av", "start_station_id": "6926.01",
         "end_station_name": "Broadway & E 14 St", "end_station_id": "5905.12",
         "start_lat": "40.7672", "start_lng": "-73.9939", "end_lat": "40.7346", "end_lng": "-73.9905",
         "member_casual": "member", "source_file": "landing/trips/month=2026-09/part-000.parquet"}
    d.update(kw)
    return json.dumps(d), offset


def run(spark, rows):
    ts = datetime(2026, 12, 5, 12, 0, 0)
    data = [(None, p, "trips", 0, o, ts, ts, "citibike_trips") for p, o in rows]
    schema = ("kafka_key string, payload string, topic string, kafka_partition int, "
              "kafka_offset long, kafka_ts timestamp, ingestion_ts timestamp, source string")
    checked = apply_rules(parse_trips(spark.createDataFrame(data, schema)), trips_rules())
    return split_valid_invalid(checked)


def test_trajet_valide(spark):
    valid, invalid = run(spark, [trip(0)])
    assert invalid.count() == 0
    r = valid.select(*SILVER_COLUMNS).first()
    assert r.duration_min == 17.24
    assert r.start_hour == 8
    assert str(r.event_date) == "2026-09-08"
    assert r.start_station_id == "6926.01"          # identifiant gardé en texte, sans perte


def test_anomalies_en_quarantaine(spark):
    rows = [
        trip(0),
        trip(1, ended_at="2026-09-08 07:00:00"),                           # arrivée avant départ
        trip(2, ended_at="2026-09-10 08:00:00"),                           # plus de 24 h
        trip(3, member_casual="robot"),                                    # type d'usager inconnu
        trip(4, start_lat="0", start_lng="0"),                             # coordonnées (0,0)
        trip(5, ride_id=""),                                               # identifiant vide
        trip(6, started_at="pas une date"),                                # date illisible
        trip(7, start_lat="", start_lng="", start_station_id="", start_station_name=""),  # sans position
    ]
    valid, invalid = run(spark, rows)
    assert valid.count() == 1
    reasons = {r.kafka_offset: set(r.rejection_reasons) for r in invalid.collect()}
    assert reasons[1] == {"arrivee_avant_depart"}
    assert reasons[2] == {"duree_superieure_24h"}
    assert reasons[3] == {"type_usager_invalide"}
    assert reasons[4] == {"depart_hors_zone"}
    assert reasons[5] == {"ride_id_manquant"}
    assert "date_depart_invalide" in reasons[6]
    assert reasons[7] == {"depart_position_manquante"}


def test_trajet_sans_station_reste_valide(spark):
    """Vélo électrique garé hors borne : ce n'est pas une erreur de données."""
    valid, _ = run(spark, [trip(0, end_station_id="", end_station_name="")])
    assert valid.count() == 1
    assert valid.first().end_station_id is None


def test_identifiant_station_normalise(spark):
    """"5980.1" (zéro final perdu dans les fichiers Citi Bike) doit devenir "5980.10"."""
    valid, _ = run(spark, [trip(0, start_station_id="5980.1", end_station_id="5980.10"),
                           trip(1, ride_id="R2", start_station_id="JC102", end_station_id="5905.12")])
    ids = {(r.ride_id, r.start_station_id, r.end_station_id) for r in valid.collect()}
    assert ("R1", "5980.10", "5980.10") in ids
    assert ("R2", "JC102", "5905.12") in ids      # les autres formats ne sont pas touchés


def test_doublons_par_ride_id(spark):
    valid, _ = run(spark, [trip(0), trip(1), trip(2, ride_id="R2")])
    assert dedup(valid, DEDUP_KEY, ["kafka_partition", "kafka_offset"]).count() == 2
