"""Producteur GBFS -> Kafka (topic station_status).

- Interroge station_status.json à intervalle régulier (respecte le TTL du flux).
- Publie un message par station, clé = station_id (=> ordre garanti par station dans une partition).
- Producteur IDEMPOTENT (enable.idempotence + acks=all) : pas de doublon côté Kafka en cas de retry.
- Les messages invalides partent dans la dead-letter queue (station_status_dlq).
- Reprise sur erreur réseau avec backoff exponentiel ; arrêt propre (flush) sur SIGTERM.
- Option RECORD_DIR : enregistre chaque snapshot brut sur disque (rejeu si l'API tombe).
"""
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gbfs_producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
URL = os.getenv("GBFS_STATUS_URL", "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_status.json")
POLL_SECONDS = int(os.getenv("GBFS_POLL_SECONDS", "60"))
TOPIC = os.getenv("GBFS_TOPIC", "station_status")
DLQ_TOPIC = os.getenv("GBFS_DLQ_TOPIC", "station_status_dlq")
RECORD_DIR = os.getenv("RECORD_DIR")  # ex. /app/data/gbfs_samples

REQUIRED_FIELDS = ("station_id", "num_bikes_available", "num_docks_available", "last_reported")

running = True


def _stop(*_):
    global running
    running = False
    log.info("Arrêt demandé, vidage du producteur...")


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "client.id": "gbfs-producer",
    "enable.idempotence": True,   # implique acks=all, retries infinis, ordre préservé
    "acks": "all",
    "compression.type": "lz4",
    "linger.ms": 50,
    "batch.size": 256 * 1024,
    "queue.buffering.max.messages": 200_000,  # tampon local => absorbe le backpressure
})

stats = {"ok": 0, "err": 0}


def on_delivery(err, msg):
    if err is not None:
        stats["err"] += 1
        log.error("Échec de livraison %s : %s", msg.key(), err)
    else:
        stats["ok"] += 1


def produce(topic, key, value):
    while True:
        try:
            producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
            return
        except BufferError:
            # File locale pleine : on laisse Kafka absorber (backpressure)
            producer.poll(0.5)


def fetch(session):
    backoff = 2
    while running:
        try:
            r = session.get(URL, timeout=20)
            r.raise_for_status()
            return r.json()
        except (requests.RequestException, ValueError) as e:
            log.warning("API GBFS indisponible (%s), nouvel essai dans %ss", e, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 120)
    return None


def main():
    log.info("Démarrage : %s -> %s (%s) toutes les %ss", URL, BOOTSTRAP, TOPIC, POLL_SECONDS)
    session = requests.Session()
    session.headers["User-Agent"] = "smartbike-student-project/1.0"
    last_feed_ts = None

    while running:
        t0 = time.time()
        feed = fetch(session)
        if feed is None:
            break

        feed_ts = feed.get("last_updated")
        if feed_ts == last_feed_ts:
            log.info("Flux inchangé (last_updated=%s), rien à publier", feed_ts)
        else:
            last_feed_ts = feed_ts
            fetched_at = datetime.now(timezone.utc).isoformat()
            stations = feed.get("data", {}).get("stations", [])

            if RECORD_DIR:
                p = Path(RECORD_DIR)
                p.mkdir(parents=True, exist_ok=True)
                (p / f"station_status_{feed_ts}.json").write_text(json.dumps(feed))

            n_dlq = 0
            for st in stations:
                st["feed_last_updated"] = feed_ts
                st["fetched_at"] = fetched_at
                value = json.dumps(st).encode()
                if not all(st.get(f) is not None for f in REQUIRED_FIELDS):
                    produce(DLQ_TOPIC, None, value)
                    n_dlq += 1
                    continue
                produce(TOPIC, str(st["station_id"]).encode(), value)
                producer.poll(0)

            producer.flush(30)
            log.info("Snapshot %s : %d stations publiées, %d en DLQ | cumul ok=%d err=%d",
                     feed_ts, len(stations) - n_dlq, n_dlq, stats["ok"], stats["err"])

        # attendre jusqu'au prochain tick, en restant interruptible
        while running and time.time() - t0 < POLL_SECONDS:
            time.sleep(1)

    producer.flush(30)
    log.info("Producteur arrêté proprement. ok=%d err=%d", stats["ok"], stats["err"])


if __name__ == "__main__":
    main()
