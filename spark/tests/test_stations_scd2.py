"""Tests de l'historique SCD2 des stations (événements Debezium -> versions)."""
import json
from datetime import datetime

from delta.tables import DeltaTable

import spark.silver.stations_scd2 as scd2


def event(offset, op, station_id="S1", capacity=20, name="W 21 St & 6 Ave", ts="2026-12-08T10:00:00Z"):
    row = {"station_id": station_id, "short_name": "6140.05", "name": name, "capacity": capacity,
           "lat": 40.74, "lon": -73.99, "region": "NYC District", "zone": "Z_40.74_-73.99",
           "is_active": True, "updated_at": ts}
    # source.ts_ms = heure du commit dans PostgreSQL, cohérente avec updated_at (comme en réalité)
    commit_ms = int(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)
    payload = {"before": row if op in ("u", "d") else None, "after": None if op == "d" else row,
               "op": op, "source": {"ts_ms": commit_ms}}
    return json.dumps(payload), offset


def apply(spark, rows):
    t = datetime(2026, 12, 8)
    data = [(None, p, scd2.TOPIC, 0, o, t, t, "postgres_cdc") for p, o in rows]
    schema = ("kafka_key string, payload string, topic string, kafka_partition int, "
              "kafka_offset long, kafka_ts timestamp, ingestion_ts timestamp, source string")
    return scd2.apply_scd2(scd2.parse_events(spark.createDataFrame(data, schema)), spark)


def history(spark):
    return spark.read.format("delta").load(scd2.TARGET).orderBy("valid_from").collect()


def test_scd2_cycle_complet(spark, tmp_path):
    scd2.TARGET = str(tmp_path / "dim_station_scd2")
    DeltaTable.createIfNotExists(spark).location(scd2.TARGET).addColumns(scd2.SCD2_SCHEMA).execute()

    # 1. snapshot initial : 1 version
    s = apply(spark, [event(0, "r", ts="2026-12-08T10:00:00Z")])
    assert s["versions_creees"] == 1
    h = history(spark)
    assert len(h) == 1 and h[0].is_current and h[0].capacity == 20

    # 2. la capacité passe à 30 : l'ancienne version est fermée, une nouvelle est créée
    s = apply(spark, [event(1, "u", capacity=30, ts="2026-12-10T09:00:00Z")])
    assert s == {"evenements_utiles": 1, "versions_fermees": 1, "versions_creees": 1}
    h = history(spark)
    assert [(r.capacity, r.is_current) for r in h] == [(20, False), (30, True)]
    assert h[0].valid_to == h[1].valid_from        # pas de trou ni de chevauchement

    # 3. REJEU des mêmes événements : rien ne doit changer (idempotence)
    s = apply(spark, [event(0, "r", ts="2026-12-08T10:00:00Z"),
                      event(1, "u", capacity=30, ts="2026-12-10T09:00:00Z")])
    assert s["evenements_utiles"] == 0
    assert len(history(spark)) == 2

    # 4. mise à jour SANS changement d'attribut (ex. simple « touch ») : ignorée
    s = apply(spark, [event(2, "u", capacity=30, ts="2026-12-11T09:00:00Z")])
    assert s["evenements_utiles"] == 0

    # 5. plusieurs changements dans le même batch : chaînés correctement
    s = apply(spark, [event(3, "u", capacity=25, ts="2026-12-12T09:00:00Z"),
                      event(4, "u", capacity=25, name="W 21 St (travaux)", ts="2026-12-13T09:00:00Z")])
    h = history(spark)
    assert [(r.capacity, r.is_current) for r in h] == [(20, False), (30, False), (25, False), (25, True)]
    assert h[2].valid_to == h[3].valid_from
    assert sum(r.is_current for r in h) == 1       # une seule version courante

    # 6. suppression : la version courante est fermée, aucune nouvelle version
    s = apply(spark, [event(5, "d", ts="2026-12-14T09:00:00Z")])
    assert s["versions_fermees"] == 1 and s["versions_creees"] == 0
    h = history(spark)
    assert len(h) == 4 and sum(r.is_current for r in h) == 0
    assert h[3].valid_to == datetime(2026, 12, 14, 9, 0)
