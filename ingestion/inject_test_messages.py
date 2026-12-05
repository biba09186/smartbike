"""Injecte des messages PIÉGÉS dans Kafka pour tester la chaîne Bronze -> Silver de bout en bout.

Messages envoyés (station_id préfixé TEST-) :
  - 1 message valide envoyé 3 fois (doublons)             -> 1 seule ligne attendue en Silver
  - 1 JSON invalide                                       -> quarantaine (json_invalide)
  - 1 nombre de vélos négatif                             -> quarantaine
  - 1 horodatage de 1970                                  -> quarantaine
  - 1 horodatage dans le futur                            -> quarantaine

docker compose exec gbfs-producer python /app/ingestion/inject_test_messages.py
"""
import json
import os
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

RUN = os.getenv("RUN_ID", datetime.now(timezone.utc).strftime("%H%M%S"))
now = int(time.time())
fetched = datetime.now(timezone.utc).isoformat()


def station(sid, **kw):
    d = {"station_id": sid, "num_bikes_available": 4, "num_ebikes_available": 0,
         "num_bikes_disabled": 0, "num_docks_available": 6, "num_docks_disabled": 0,
         "is_installed": 1, "is_renting": 1, "is_returning": 1,
         "last_reported": now - 30, "feed_last_updated": now, "fetched_at": fetched}
    d.update(kw)
    return json.dumps(d)


ok = f"TEST-{RUN}-OK"
messages = [
    (ok, station(ok)), (ok, station(ok)), (ok, station(ok)),
    (f"TEST-{RUN}-JSON", '{"station_id": "TEST-' + RUN + '-JSON", cassé'),
    (f"TEST-{RUN}-NEG", station(f"TEST-{RUN}-NEG", num_bikes_available=-5)),
    (f"TEST-{RUN}-1970", station(f"TEST-{RUN}-1970", last_reported=86400)),
    (f"TEST-{RUN}-FUTUR", station(f"TEST-{RUN}-FUTUR", last_reported=now + 7200)),
]

p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"), "enable.idempotence": True})
for key, value in messages:
    p.produce("station_status", key=key.encode(), value=value.encode())
p.flush(10)
print(f"RUN_ID={RUN} : {len(messages)} messages piégés envoyés (préfixe TEST-{RUN}-)")
