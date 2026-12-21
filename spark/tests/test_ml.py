"""Tests ML : features sans fuite, étiquettes à t+30, découpage temporel."""
from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

from spark.gold.transforms import build_dim_date
from spark.ml.features import add_labels, build_features
from spark.ml.train import PURGE, best_threshold, prf, temporal_folds, temporal_split

T0 = datetime(2026, 12, 9, 13, 0)           # 8 h à New York


def status(spark, bikes, start=T0):
    rows = []
    for i, b in enumerate(bikes):
        if b is None:
            continue                          # trou de collecte
        ts = start + timedelta(minutes=15 * i)
        local = ts - timedelta(hours=5)
        rows.append(("S1", 1, ts, local, int(local.strftime("%Y%m%d")), b, 20 - b, float(b), 0.0, 20,
                     b / 20, b == 0, b == 20, True))
    return spark.createDataFrame(rows, (
        "station_id string, station_sk long, bucket_ts timestamp, bucket_local timestamp, date_key int, "
        "bikes_last int, docks_last int, bikes_avg double, ebikes_avg double, capacity int, "
        "fill_rate double, is_empty boolean, is_full boolean, renting_all_bucket boolean"))


def feats(spark, st):
    dim = spark.createDataFrame([("S1", "6140.05", True)], "station_id string, short_name string, is_current boolean")
    weather = spark.createDataFrame([(2026120907, 3.0, 0.0, 10.0), (2026120908, 4.0, 9.0, 10.0)],
                                    "weather_key long, temperature_c double, precipitation_mm double, wind_kmh double")
    prof = spark.createDataFrame([("6140.05", False, 8, 6.0, 2.0, -4.0)],
                                 "short_name string, is_weekend boolean, target_hour int, "
                                 "prof_departures double, prof_arrivals double, prof_net_flow double")
    return build_features(st, dim, build_dim_date(spark), weather, prof)


def by_time(df):
    return {r.bucket_ts: r for r in df.collect()}


def test_features_et_etiquettes(spark):
    st = status(spark, [10, 8, 4, 0])
    f = feats(spark, st)
    r = by_time(f)[T0 + timedelta(minutes=30)]
    assert (r.delta_15, r.delta_30, r.has_history) == (-4.0, -6.0, 1.0)
    assert r.bikes_mean_1h == pytest.approx((10 + 8 + 4) / 3)
    first = by_time(f)[T0]
    assert first.precipitation_mm == 0.0      # météo de 7 h (connue), pas celle de 8 h
    assert first.prof_net_flow == -4.0
    lab = by_time(add_labels(f, st))
    assert len(lab) == 2                      # les 2 derniers n'ont pas d'état à t+30
    assert lab[T0 + timedelta(minutes=15)].y_empty == 1.0 and lab[T0].bikes_30 == 4.0


def test_pas_de_fuite_du_futur(spark):
    """Changer le futur ne doit changer AUCUNE feature du passé."""
    a = by_time(feats(spark, status(spark, [10, 8, 4, 0])))
    b = by_time(feats(spark, status(spark, [10, 8, 20, 20])))
    for t in (T0, T0 + timedelta(minutes=15)):
        assert a[t] == b[t]


def test_trou_de_collecte(spark):
    r = by_time(feats(spark, status(spark, [10, None, None, None, None, None, 5])))[T0 + timedelta(minutes=90)]
    assert r.has_history == 0.0 and r.delta_15 == 0.0 and r.bikes_mean_1h == 5.0


def test_decoupage_temporel_avec_purge():
    times = [T0 + timedelta(minutes=15 * i) for i in range(100)]
    dev, first_test = temporal_split(times)
    assert first_test - dev[-1] > PURGE
    for tr_end, va_start, va_end in temporal_folds(dev):
        assert tr_end < va_start <= va_end <= dev[-1]


def test_seuil_et_f1(spark):
    assert prf(5, 5, 0) == {"precision": 0.5, "recall": 1.0, "f1": pytest.approx(2 / 3)}
    oof = spark.createDataFrame([(0.1, 0.0)] * 5 + [(0.35, 1.0)] * 5 + [(0.9, 1.0)] * 2, "p double, y double")
    assert 0.1 < best_threshold(oof) <= 0.35


def test_demande_grille_lags_sans_fuite(spark):
    from spark.ml.demand import build_dataset
    start = datetime(2026, 9, 1)
    hours = [start + timedelta(hours=i) for i in range(24 * 9)]
    # 1 départ à chaque heure paire, 1 arrivée à 8 h tous les jours ; heures impaires absentes (=0)
    rows = [("6140.05", h, (h.hour + 1) % 2, int(h.hour == 8)) for h in hours if (h.hour + 1) % 2 or h.hour == 8]
    trips = spark.createDataFrame(rows, "short_name string, hour_ts timestamp, departures int, arrivals int")
    dim = spark.createDataFrame([("S1", "6140.05", True)], "station_id string, short_name string, is_current boolean")
    weather = spark.createDataFrame([], "weather_key long, temperature_c double, precipitation_mm double, wind_kmh double")
    d = {r.bucket_ts: r for r in build_dataset(trips, dim, build_dim_date(spark), weather).collect()}
    assert min(d) == start + timedelta(hours=167)        # 7 jours d'historique requis
    # la grille s'arrête à la dernière heure avec un trajet (22 h, 23 h est vide) ;
    # 22 h n'a pas d'étiquette (heure suivante inconnue) -> dernière ligne = 21 h
    assert max(d) == datetime(2026, 9, 9, 21)
    r = d[datetime(2026, 9, 8, 7)]                        # fin de 7 h -> on prédit 8 h
    assert (r.dep_h, r.dep_h1, r.y_dep, r.y_arr) == (0.0, 1.0, 1.0, 1.0)
    assert r.arr_veille == 1.0 and r.arr_sem == 1.0 and r.arr_moy_7j == 1.0
    assert r.dep_moy_24h == 0.5 and r.day_of_week == 2.0          # 8 sept. 2026 = mardi
    assert len(d) == (len(hours) - 1) - 167 - 1          # grille complète, heures sans trajet incluses


def test_top20_et_sante_du_modele(spark):
    from spark.ml.score import model_health, rebalancing_top20
    pred = spark.createDataFrame([
        # station calme qui va se vider / station très fréquentée qui va se vider / station sans risque
        ("A", 1, T0, T0 + timedelta(minutes=30), 1, 19, 20.0, 0.0, 0.9, 0.0, True, False, 0.5, 0.5),
        ("B", 2, T0, T0 + timedelta(minutes=30), 1, 19, 20.0, 0.0, 0.8, 0.0, True, False, 9.0, 1.0),
        ("C", 3, T0, T0 + timedelta(minutes=30), 18, 2, 20.0, 19.0, 0.0, 0.7, False, True, 0.0, 6.0),
        ("D", 4, T0, T0 + timedelta(minutes=30), 10, 10, 20.0, 10.0, 0.1, 0.1, False, False, 5.0, 5.0)],
        "station_id string, station_sk long, bucket_ts timestamp, target_ts timestamp, bikes_last int, "
        "docks_last int, places double, bikes_pred double, p_empty double, p_full double, alert_empty boolean, "
        "alert_full boolean, prof_departures double, prof_arrivals double").withColumn("bucket_local", F.col("bucket_ts"))
    dim = spark.createDataFrame([(i, f"S{i}", f"{i}.01", "NYC District", 40.7, -73.9) for i in range(1, 5)],
                                "station_sk long, name string, short_name string, region string, lat double, lon double")
    top = rebalancing_top20(pred, dim).orderBy("rank").collect()
    assert [r.name for r in top] == ["S2", "S3", "S1"]           # D n'est pas à risque ; B passe avant A
    assert top[0].action == "apporter des vélos" and top[0].bikes_to_move == 10
    assert top[1].action == "retirer des vélos" and top[1].bikes_to_move == 9

    real = spark.createDataFrame([(s, T0 + timedelta(minutes=30), b, b == 0, b == 20, True)
                                  for s, b in [("A", 0), ("B", 3), ("C", 20), ("D", 10)]],
                                 "station_id string, bucket_ts timestamp, bikes_last int, is_empty boolean, "
                                 "is_full boolean, renting_all_bucket boolean")
    h = model_health(pred, real).first()
    assert h.n_stations == 4 and h.mae_model == 1.0 and h.mae_persistence == 1.25   # erreurs 0+3+1+0 et 1+2+2+0
    assert h.f1_empty == 0.667 and h.f1_full == 1.0 and not h.drift
