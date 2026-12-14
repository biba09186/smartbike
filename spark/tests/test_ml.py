"""Tests ML : features sans fuite, étiquettes à t+30, découpage temporel."""
from datetime import datetime, timedelta

import pytest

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
