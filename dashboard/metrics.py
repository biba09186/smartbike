"""Indicateurs de surveillance pour Prometheus / Grafana (servis sur http://dashboard:8050/metrics).

Ce que l'on mesure, et comment :
  - DÉBIT Kafka      : dernière position (offset) de chaque topic ; Grafana en déduit les messages/minute.
  - RETARD (lag)     : dernière position Kafka - position atteinte par le job Bronze, lue dans son
                       checkpoint (Spark Structured Streaming ne range pas ses positions dans Kafka :
                       un outil standard comme kafka-exporter ne les verrait pas).
  - LATENCE de bout en bout : heure d'écriture de la dernière prédiction Gold - heure à laquelle le
                       producteur a relevé la mesure la plus récente qu'elle contient.
  - QUALITÉ          : taux de lignes rejetées du dernier batch Silver (table quality_report).
  - MÉTIER / MODÈLE  : stations en alerte, erreur du modèle et de la persistance, dérive.
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.dataset as pads
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import CollectorRegistry, Gauge, generate_latest
from pyarrow import fs
from fastapi.responses import Response

from app import BUCKET, table

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPICS = ["station_status", "weather", "trips", "station_status_dlq",
          "pg.referentiel.stations", "pg.referentiel.maintenance_tickets", "pg.referentiel.subscribers"]
BRONZE_JOBS = ["bronze_station_status", "bronze_weather", "bronze_trips", "bronze_referentiel_cdc"]


def since(col: str, when: datetime):
    """Filtre « col >= when » (les horodatages Delta écrits par Spark sont en UTC)."""
    when = when.to_pydatetime() if hasattr(when, "to_pydatetime") else when
    return pads.field(col) >= pa.scalar(when.replace(tzinfo=timezone.utc), type=pa.timestamp("us", tz="UTC"))


def s3() -> fs.S3FileSystem:
    scheme, host = os.getenv("MINIO_ENDPOINT", "http://minio:9000").split("://")
    return fs.S3FileSystem(endpoint_override=host, scheme=scheme, access_key=os.environ["MINIO_ROOT_USER"],
                           secret_key=os.environ["MINIO_ROOT_PASSWORD"])


def kafka_end_offsets() -> dict:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "smartbike-metrics", "enable.auto.commit": False})
    try:
        meta = c.list_topics(timeout=5).topics
        out = {}
        for t in TOPICS:
            if t not in meta:
                continue
            out[t] = sum(c.get_watermark_offsets(TopicPartition(t, p), timeout=5)[1] for p in meta[t].partitions)
        return out
    finally:
        c.close()


def bronze_offsets(fsys) -> dict:
    """Position atteinte par chaque job Bronze : dernier batch TERMINÉ (commits/N -> offsets/N)."""
    out = {}
    for job in BRONZE_JOBS:
        base = f"{BUCKET}/_checkpoints/{job}"
        try:
            done = [int(i.base_name) for i in fsys.get_file_info(fs.FileSelector(f"{base}/commits"))
                    if i.base_name.isdigit()]
            if not done:
                continue
            with fsys.open_input_stream(f"{base}/offsets/{max(done)}") as f:
                lines = f.read().decode().splitlines()
            for topic, parts in json.loads(lines[-1]).items():
                out[topic] = sum(parts.values())
        except Exception:
            continue
    return out


def render():
    reg = CollectorRegistry()
    g = lambda name, doc, labels=(): Gauge(name, doc, labels, registry=reg)
    up = g("smartbike_up", "1 si la source répond", ["source"])
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    # --- Kafka : débit et retard
    try:
        end = kafka_end_offsets()
        up.labels("kafka").set(1)
    except Exception:
        end = {}
        up.labels("kafka").set(0)
    fsys = s3()
    done = bronze_offsets(fsys)
    end_g = g("smartbike_kafka_end_offset", "Nombre total de messages écrits dans le topic", ["topic"])
    lag_g = g("smartbike_consumer_lag", "Messages pas encore copiés dans Bronze", ["topic"])
    for t, v in end.items():
        end_g.labels(t).set(v)
        if t in done:
            lag_g.labels(t).set(max(0, v - done[t]))

    # --- latence de bout en bout et fraîcheur
    age = g("smartbike_data_age_seconds", "Âge de la donnée la plus récente", ["couche"])
    alerts = g("smartbike_stations_alert", "Stations en alerte dans 30 min", ["type"])
    pred = table("predictions", filt=since("bucket_ts", now - timedelta(hours=2)),
                 columns=["bucket_ts", "scored_ts", "alert_empty", "alert_full", "station_id"])
    up.labels("gold").set(1 if len(pred) else 0)
    if len(pred):
        scored = pred["scored_ts"].max()
        age.labels("gold").set((now - scored).total_seconds())
        last = pred[pred["bucket_ts"] == pred["bucket_ts"].max()]
        alerts.labels("vide").set(int(last["alert_empty"].sum()))
        alerts.labels("pleine").set(int(last["alert_full"].sum()))
        days = sorted({(scored - timedelta(days=1)).date(), scored.date()})
        silver = table("station_status", layer="silver", filt=pads.field("event_date").isin(days) & since("observed_ts", scored - timedelta(hours=1)),
                       columns=["observed_ts", "ingestion_ts"])
        if len(silver):
            age.labels("silver").set((now - silver["observed_ts"].max()).total_seconds())
            included = silver[silver["ingestion_ts"] <= scored]
            if len(included):
                g("smartbike_e2e_latency_seconds", "Mesure relevée -> prédiction écrite en Gold (secondes)").set(
                    (scored - included["observed_ts"].max()).total_seconds())

    # --- qualité : dernier batch Silver de chaque source
    rej = g("smartbike_reject_rate", "Part des lignes rejetées au dernier batch Silver", ["flux"])
    rows = g("smartbike_silver_rows_last_batch", "Lignes lues au dernier batch Silver", ["flux"])
    q = table("quality_report", layer="silver", filt=since("processed_ts", now - timedelta(days=2)))
    if len(q):
        for job, grp in q.sort_values("processed_ts").groupby("job"):
            r = grp.iloc[-1]
            flux = job.removeprefix("silver_")
            rej.labels(flux).set(float(r["reject_rate"] or 0))
            rows.labels(flux).set(int(r["n_input"]))

    # --- santé du modèle
    mae = g("smartbike_model_mae", "Erreur moyenne en vélos à 30 min (dernière vérification)", ["methode"])
    f1 = g("smartbike_model_f1", "Score F1 de détection à 30 min", ["type"])
    h = table("model_health")
    # seulement les vérifications des 3 dernières heures : un vieux résultat ne doit pas passer pour actuel
    h = h[(h["n_stations"] >= 100) & (h["target_ts"] >= now - timedelta(hours=3))].sort_values("target_ts") if len(h) else h
    if len(h):
        r = h.iloc[-1]
        mae.labels("modele").set(float(r["mae_model"]))
        mae.labels("persistance").set(float(r["mae_persistence"]))
        g("smartbike_model_drift", "1 si le modèle fait pire que la persistance (+10 %)").set(1 if r["drift"] else 0)
        for k in ("empty", "full"):
            if r[f"f1_{k}"] == r[f"f1_{k}"]:          # pas NaN
                f1.labels("vide" if k == "empty" else "pleine").set(float(r[f"f1_{k}"]))
    g("smartbike_metrics_generated_timestamp", "Heure de calcul de ces indicateurs").set(time.time())
    return Response(generate_latest(reg), media_type="text/plain; version=0.0.4")
