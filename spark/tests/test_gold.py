"""Tests des calculs Gold (dimensions, version SCD2 valable à une date, faits)."""
from datetime import date, datetime

from spark.gold.transforms import (UNKNOWN_SK, attach_station_version, build_dim_date, build_dim_station,
                                   build_dim_time, status_15min, trips_hourly)

SCD2 = ("station_id string, short_name string, name string, capacity int, lat double, lon double, "
        "region string, zone string, is_active boolean, attr_hash string, valid_from timestamp, "
        "valid_to timestamp, is_current boolean, change_op string, kafka_offset long")


def dim(spark):
    """Station S1 : 20 places jusqu'au 10/12 9 h, puis 30 places. Station S2 : 10 places, sans région."""
    t0, t1 = datetime(2026, 12, 8, 15, 0), datetime(2026, 12, 10, 9, 0)
    rows = [("S1", "6140.05", "W 21 St", 20, 40.7, -73.9, "NYC District", "Z", True, "h1", t0, t1, False, "r", 0),
            ("S1", "6140.05", "W 21 St", 30, 40.7, -73.9, "NYC District", "Z", True, "h2", t1, None, True, "u", 1),
            ("S2", "5905.12", "Broadway", 10, 40.7, -73.9, None, "Z", True, "h3", t0, None, True, "r", 2)]
    return build_dim_station(spark.createDataFrame(rows, SCD2))


def test_dimensions_calendrier_et_heures(spark):
    d = {r.date: r for r in build_dim_date(spark).collect()}
    assert len(d) == 730
    assert d[date(2026, 9, 7)].day_type == "ferie"          # Labor Day (constaté dans l'analyse météo)
    assert d[date(2026, 12, 12)].day_type == "weekend"      # samedi
    assert d[date(2026, 12, 8)].day_type == "semaine" and d[date(2026, 12, 8)].day_name == "mardi"
    t = {r.time_key: r for r in build_dim_time(spark).collect()}
    assert len(t) == 96 and t[815].label == "08:15" and t[815].period == "pointe_matin"
    assert t[1745].period == "pointe_soir" and t[300].period == "nuit"


def test_dim_station_region_et_station_inconnue(spark):
    rows = {(r.station_id, r.capacity): r for r in dim(spark).collect()}
    assert rows[("S2", 10)].region == "Sans région"
    assert rows[(None, None)].station_sk == UNKNOWN_SK
    assert len({r.station_sk for r in rows.values()}) == 4          # une clé par version


def test_version_valable_a_la_date(spark):
    facts = spark.createDataFrame(
        [("S1", datetime(2026, 12, 4, 12, 0)),    # AVANT le chargement du référentiel -> 1re version
         ("S1", datetime(2026, 12, 9, 12, 0)),    # pendant la 1re version
         ("S1", datetime(2026, 12, 10, 9, 0)),    # pile au changement -> nouvelle version
         ("S9", datetime(2026, 12, 9, 12, 0))],   # station absente du référentiel
        "station_id string, ts timestamp")
    out = {(r.station_id, r.ts): r for r in attach_station_version(facts, dim(spark), "station_id", "ts").collect()}
    assert out[("S1", datetime(2026, 12, 4, 12, 0))].capacity == 20
    assert out[("S1", datetime(2026, 12, 9, 12, 0))].capacity == 20
    assert out[("S1", datetime(2026, 12, 10, 9, 0))].capacity == 30
    assert out[("S9", datetime(2026, 12, 9, 12, 0))].station_sk == UNKNOWN_SK
    assert len(out) == 4                                               # aucune ligne dupliquée


def test_fait_quart_d_heure(spark):
    cols = ("station_id string, last_reported_ts timestamp, num_bikes_available int, "
            "num_ebikes_available int, num_docks_available int, is_renting boolean")
    # 13:02 et 13:10 UTC = même quart d'heure 13:00 UTC = 08:00 à New York (UTC-5 en décembre)
    rows = [("S1", datetime(2026, 12, 9, 13, 2), 3, 1, 17, True),
            ("S1", datetime(2026, 12, 9, 13, 10), 0, 0, 20, True),
            ("S1", datetime(2026, 12, 9, 13, 16), 20, 5, 0, True)]
    out = sorted(status_15min(spark.createDataFrame(rows, cols), dim(spark)).collect(), key=lambda r: r.bucket_ts)
    q1, q2 = out
    assert q1.nb_obs == 2 and q1.bikes_avg == 1.5 and q1.bikes_last == 0
    assert q1.is_empty and not q1.is_full and q1.share_obs_empty == 0.5
    assert q1.date_key == 20261209 and q1.time_key == 800 and q1.weather_key == 2026120908
    assert q1.capacity == 20 and q1.fill_rate == 0.0
    assert q2.time_key == 815 and q2.is_full and q2.fill_rate == 1.0


def test_fait_trajets_par_heure(spark):
    cols = "start_station_id string, end_station_id string, started_at timestamp, ended_at timestamp, " \
           "member_casual string, rideable_type string, duration_min double"
    rows = [("6140.05", "5905.12", datetime(2026, 9, 8, 8, 5), datetime(2026, 9, 8, 8, 20), "member", "electric_bike", 15.0),
            ("6140.05", "5905.12", datetime(2026, 9, 8, 8, 40), datetime(2026, 9, 8, 9, 5), "casual", "classic_bike", 25.0),
            ("5905.12", "6140.05", datetime(2026, 9, 8, 23, 50), datetime(2026, 9, 9, 0, 10), "member", "classic_bike", 20.0)]
    out = {(r.short_name, r.hour_ts): r for r in trips_hourly(spark.createDataFrame(rows, cols), dim(spark)).collect()}
    a = out[("6140.05", datetime(2026, 9, 8, 8))]
    assert (a.departures, a.arrivals, a.net_flow, a.member_departures, a.ebike_departures) == (2, 0, -2, 1, 1)
    b = out[("5905.12", datetime(2026, 9, 8, 8))]
    assert (b.departures, b.arrivals, b.net_flow) == (0, 1, 1)
    night = out[("6140.05", datetime(2026, 9, 9, 0))]               # arrivée après minuit -> jour suivant
    assert night.arrivals == 1 and night.event_date == date(2026, 9, 9)
    assert a.station_sk != UNKNOWN_SK                                # trajets de septembre -> 1re version


def test_cube_disponibilite(spark):
    from spark.gold.cube import CUBE_DISPO
    cols = ("station_id string, last_reported_ts timestamp, num_bikes_available int, "
            "num_ebikes_available int, num_docks_available int, is_renting boolean")
    rows = [("S1", datetime(2026, 12, 9, 13, 2), 0, 0, 20, True),      # mardi 8 h NY : vide
            ("S2", datetime(2026, 12, 9, 13, 2), 5, 0, 5, True),       # mardi 8 h NY : ni vide ni pleine
            ("S1", datetime(2026, 12, 12, 18, 0), 20, 0, 0, True)]     # samedi 13 h NY : pleine
    status_15min(spark.createDataFrame(rows, cols), dim(spark)).createOrReplaceTempView("fact_station_status_15min")
    dim(spark).createOrReplaceTempView("dim_station")
    build_dim_date(spark).createOrReplaceTempView("dim_date")
    build_dim_time(spark).createOrReplaceTempView("dim_time")
    c = {(r.region, r.day_type, r.period): r for r in spark.sql(CUBE_DISPO).collect()}
    total = c[("(tous)", "(tous)", "(tous)")]
    assert total.nb_quarts_heure == 3 and total.pct_vide == 33.3 and total.pct_pleine == 33.3
    assert c[("(tous)", "semaine", "pointe_matin")].pct_vide == 50.0
    assert c[("NYC District", "weekend", "(tous)")].pct_pleine == 100.0
    assert c[("Sans région", "(tous)", "(tous)")].nb_quarts_heure == 1
