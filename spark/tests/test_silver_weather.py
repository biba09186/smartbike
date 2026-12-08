"""Tests des transformations et règles qualité de la météo."""
import json
from datetime import datetime

from pyspark.sql import functions as F

from spark.quality.rules import apply_rules, split_valid_invalid
from spark.silver.silver_job import dedup
from spark.silver.weather_transform import DEDUP_KEY, SILVER_COLUMNS, parse_weather, weather_rules


def obs(offset, **kw):
    d = {"observation_time": "2026-09-27T14:00", "timezone": "America/New_York",
         "latitude": 40.75, "longitude": -73.99, "api": "archive",
         "fetched_at": "2026-12-08T10:00:00+00:00", "temperature_2m": 16.0, "precipitation": 6.2,
         "rain": 6.2, "snowfall": 0.0, "wind_speed_10m": 25.0, "relative_humidity_2m": 95.0,
         "weather_code": 63}
    d.update(kw)
    return json.dumps(d), offset


def run(spark, rows):
    ts = datetime(2026, 12, 8, 10, 0, 0)
    data = [("nyc", p, "weather", 0, o, ts, ts, "open_meteo") for p, o in rows]
    schema = ("kafka_key string, payload string, topic string, kafka_partition int, "
              "kafka_offset long, kafka_ts timestamp, ingestion_ts timestamp, source string")
    return split_valid_invalid(apply_rules(parse_weather(spark.createDataFrame(data, schema)), weather_rules()))


def test_mesure_valide(spark):
    valid, invalid = run(spark, [obs(0)])
    assert invalid.count() == 0
    r = valid.select(*SILVER_COLUMNS).first()
    assert r.observation_ts == datetime(2026, 9, 27, 14, 0)   # heure locale conservée telle quelle
    assert r.hour == 14
    assert r.is_rainy is True
    assert r.precipitation_mm == 6.2


def test_valeurs_aberrantes(spark):
    rows = [obs(0), obs(1, temperature_2m=80.0), obs(2, precipitation=-1.0),
            obs(3, wind_speed_10m=None), obs(4, observation_time="hier")]
    valid, invalid = run(spark, rows)
    assert valid.count() == 1
    reasons = {r.kafka_offset: set(r.rejection_reasons) for r in invalid.collect()}
    assert reasons[1] == {"temperature_hors_bornes"}
    assert reasons[2] == {"precipitation_hors_bornes"}
    assert reasons[3] == {"vent_hors_bornes"}
    assert reasons[4] == {"heure_invalide"}


def test_le_job_se_charge_sans_spark_demarre():
    """Régression : weather_silver.py plantait à l'import (F.desc avant le démarrage de Spark)."""
    import subprocess
    import sys
    code = "import spark.silver.weather_silver as m; assert callable(m.SPEC.order)"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_la_version_la_plus_recente_gagne(spark):
    """Même heure reçue 2 fois (prévision puis archive) : on garde la plus récente."""
    rows = [obs(0, api="forecast", fetched_at="2026-09-27T20:00:00+00:00", precipitation=2.0),
            obs(1, api="archive", fetched_at="2026-12-08T10:00:00+00:00", precipitation=6.2)]
    valid, _ = run(spark, rows)
    kept = dedup(valid, DEDUP_KEY, [F.desc("fetched_ts")]).collect()
    assert len(kept) == 1
    assert kept[0].api == "archive" and kept[0].precipitation_mm == 6.2
