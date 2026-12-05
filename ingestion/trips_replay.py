"""Rejeu de l'historique des trajets (landing Parquet) dans Kafka, topic `trips`.

Principe Kappa : l'historique passe par Kafka, comme le temps réel, et sera traité
par le MÊME code Spark (Bronze -> Silver).

- Ordre : chaque fichier est trié par heure de départ (started_at) avant envoi.
- Clé Kafka = station de départ => les trajets d'une station restent ordonnés dans une partition.
- Vitesse paramétrable : --rate N messages/seconde (0 = au maximum).
- Producteur idempotent (pas de doublon côté Kafka en cas de retry).

docker compose run --rm trips-tools /app/ingestion/trips_replay.py --months 2026-09 --rate 0
"""
import argparse
import json
import os
import time

import pyarrow.compute as pc
import pyarrow.parquet as pq
from confluent_kafka import Producer
from pyarrow import fs

from download_trips import landing_dir, s3

TOPIC = os.getenv("TRIPS_TOPIC", "trips")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", nargs="+", required=True)
    ap.add_argument("--rate", type=float, default=0, help="messages/seconde (0 = maximum)")
    ap.add_argument("--limit", type=int, default=0, help="nombre max de trajets (0 = tous), pour tester")
    args = ap.parse_args()

    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        "client.id": "trips-replay",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 100,
        "batch.size": 1024 * 1024,
        "queue.buffering.max.messages": 500_000,
    })
    s3fs = s3()
    sent, t0 = 0, time.time()
    errors = {"n": 0}

    def on_delivery(err, _msg):
        if err is not None:
            errors["n"] += 1

    for month in args.months:
        files = sorted(f.path for f in s3fs.get_file_info(fs.FileSelector(landing_dir(month)))
                       if f.path.endswith(".parquet"))
        if not files:
            print(f"[{month}] rien en landing : lancer d'abord download_trips.py", flush=True)
            continue
        for path in files:
            table = pq.read_table(path, filesystem=s3fs)
            table = table.take(pc.sort_indices(table, sort_keys=[("started_at", "ascending")]))
            source_file = path.split("/", 1)[1]
            for batch in table.to_batches(max_chunksize=20_000):
                for row in batch.to_pylist():
                    row["source_file"] = source_file
                    key = row.get("start_station_id") or row.get("ride_id") or ""
                    while True:
                        try:
                            producer.produce(TOPIC, key=key.encode(), value=json.dumps(row).encode(),
                                             on_delivery=on_delivery)
                            break
                        except BufferError:          # file locale pleine -> backpressure
                            producer.poll(0.5)
                    sent += 1
                    if args.rate and sent % 1000 == 0:   # limitation de débit
                        expected = sent / args.rate
                        elapsed = time.time() - t0
                        if expected > elapsed:
                            time.sleep(expected - elapsed)
                    if args.limit and sent >= args.limit:
                        break
                producer.poll(0)
                if sent % 500_000 < 20_000:
                    el = time.time() - t0
                    print(f"  {sent:,} trajets envoyés ({sent / max(el, 1e-9):,.0f}/s)", flush=True)
                if args.limit and sent >= args.limit:
                    break
            print(f"[{month}] {path} rejoué", flush=True)
            if args.limit and sent >= args.limit:
                break

    producer.flush(120)
    el = time.time() - t0
    print(f"Rejeu terminé : {sent:,} trajets en {el:.0f} s ({sent / max(el, 1e-9):,.0f}/s), "
          f"erreurs de livraison : {errors['n']}", flush=True)


if __name__ == "__main__":
    main()
