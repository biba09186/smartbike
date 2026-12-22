"""RGPD : pseudonymisation dès Bronze, état actuel des abonnés, droit à l'effacement."""
import json

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark.rgpd import lakehouse, pseudo
from spark.silver import subscribers_silver as subs

KEY = "cle-de-test-tres-secrete-0123456789"
SID = "bdd640fb-0667-1ad1-1c80-317fa3b1799d"
TS = 1796742217931                        # 2026-12-08


def raw(op="r", after=True, before=None, sid=SID, birth=1965):
    row = {"subscriber_id": sid, "first_name": "Danielle", "last_name": "Johnson",
           "email": "danielle.johnson@example.com", "phone": "+1-433-218-1960", "birth_year": birth,
           "home_lat": 40.679106, "home_lon": -73.902165, "plan": "mensuel", "consent_marketing": False,
           "signup_date": 18618, "updated_at": "2026-12-08T15:03:27.530930Z"}
    return json.dumps({"before": before, "after": row if after else None, "op": op,
                       "source": {"ts_ms": TS, "snapshot": "true", "db": "smartbike"}, "ts_ms": TS})


def bronze_rows(spark, rows):
    return spark.createDataFrame(rows, "kafka_key string, payload string, topic string, kafka_offset long")


def test_masque_supprime_les_identifiants_et_garde_l_utile(spark):
    df = bronze_rows(spark, [(json.dumps({"subscriber_id": SID}), raw(), pseudo.TOPIC, 1)])
    out = pseudo.protect(df, KEY).first()
    for secret_value in ["Danielle", "Johnson", "example.com", "433-218", SID, "40.679106", "1965"]:
        assert secret_value not in out.payload and secret_value not in out.kafka_key
    after = json.loads(out.payload)["after"]
    assert after["subscriber_key"] == pseudo.pseudonym_py(SID, KEY)          # même calcul Spark / Python
    assert json.loads(out.kafka_key) == {"subscriber_key": pseudo.pseudonym_py(SID, KEY)}
    assert after["age_band"] == "55-64"                                      # 2026 - 1965 = 61 ans
    assert after["home_zone"] == "40.65;-73.95"                              # carreau de 0,05°
    assert after["signup_month"] == "2020-12"
    assert after["plan"] == "mensuel" and after["consent_marketing"] is False


def test_suppression_debezium_et_autres_topics(spark):
    delete = raw(op="d", after=False, before={"subscriber_id": SID})
    df = bronze_rows(spark, [(json.dumps({"subscriber_id": SID}), delete, pseudo.TOPIC, 2),
                             ('{"station_id":"1"}', '{"after":{"name":"W 21 St"}}', "pg.referentiel.stations", 3)])
    out = {r.topic: r for r in pseudo.protect(df, KEY).collect()}
    d = json.loads(out[pseudo.TOPIC].payload)
    assert d["op"] == "d" and d.get("after") is None       # champ vide : absent du JSON
    assert d["before"]["subscriber_key"] == pseudo.pseudonym_py(SID, KEY)
    assert out["pg.referentiel.stations"].payload == '{"after":{"name":"W 21 St"}}'   # stations intactes


def test_cle_differente_pseudonyme_different():
    assert pseudo.pseudonym_py(SID, KEY) != pseudo.pseudonym_py(SID, KEY + "x")
    assert len(pseudo.pseudonym_py(SID, KEY)) == 64


@pytest.fixture
def tables(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(subs, "TARGET", str(tmp_path / "silver"))
    monkeypatch.setattr(lakehouse, "SILVER", str(tmp_path / "silver"))
    monkeypatch.setattr(lakehouse, "BRONZE", str(tmp_path / "bronze"))
    DeltaTable.createIfNotExists(spark).location(subs.TARGET).addColumns(subs.SCHEMA).execute()
    return tmp_path


def masked_batch(spark, events):
    rows = [(json.dumps({"subscriber_id": sid}), payload, pseudo.TOPIC, off) for off, sid, payload in events]
    return pseudo.protect(bronze_rows(spark, rows), KEY)


def test_silver_insere_met_a_jour_puis_supprime(spark, tables):
    other = "07a0ca6e-0822-e8f3-6c03-1199972a8469"
    b1 = masked_batch(spark, [(1, SID, raw()), (2, other, raw(sid=other)), (3, SID, raw(op="u", birth=1990))])
    st = subs.apply(subs.latest_events(b1), spark)
    assert st["inseres"] == 2
    t = spark.read.format("delta").load(subs.TARGET)
    assert t.filter(F.col("subscriber_key") == pseudo.pseudonym_py(SID, KEY)).first().age_band == "35-44"
    b2 = masked_batch(spark, [(4, SID, raw(op="d", after=False, before={"subscriber_id": SID}))])
    assert subs.apply(subs.latest_events(b2), spark)["supprimes"] == 1
    assert spark.read.format("delta").load(subs.TARGET).count() == 1


def test_effacement_detruit_aussi_les_anciennes_versions(spark, tables):
    other = "07a0ca6e-0822-e8f3-6c03-1199972a8469"
    b = masked_batch(spark, [(1, SID, raw()), (2, other, raw(sid=other))])
    b.write.format("delta").save(lakehouse.BRONZE)
    subs.apply(subs.latest_events(b), spark)
    key = pseudo.pseudonym_py(SID, KEY)
    lakehouse.erase(spark, key)
    bronze = spark.read.format("delta").load(lakehouse.BRONZE)
    assert bronze.count() == 1 and key not in bronze.first().kafka_key          # l'autre abonné reste
    assert spark.read.format("delta").load(lakehouse.SILVER).count() == 1
    assert lakehouse.leftover_files(spark, lakehouse.BRONZE) == []              # plus aucun ancien fichier
    assert lakehouse.leftover_files(spark, lakehouse.SILVER) == []
    with pytest.raises(Exception):                                             # voyage dans le temps impossible
        lakehouse.read_all(spark.read.format("delta").option("versionAsOf", 0).load(lakehouse.BRONZE))


def test_profil_gold_respecte_le_k_anonymat(spark):
    from spark.gold.subscribers_profile import profile
    rows = ([("25-34", "40.70;-74.00", "annuel", True)] * 6        # groupe de 6 : publié tel quel
            + [("25-34", "40.75;-73.95", "annuel", False)] * 3     # 3 + 2 -> fusionnés en « autre » (5)
            + [("25-34", "40.65;-73.90", "annuel", False)] * 2
            + [("65+", "40.60;-74.05", "mensuel", False)])          # seul : supprimé
    df = spark.createDataFrame(rows, "age_band string, home_zone string, plan string, consent_marketing boolean")
    out = {(r.age_band, r.home_zone): r.subscribers for r in profile(df).collect()}
    assert out == {("25-34", "40.70;-74.00"): 6, ("25-34", "autre"): 5}
