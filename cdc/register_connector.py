"""Enregistre (ou met à jour) le connecteur Debezium PostgreSQL dans Kafka Connect.

Le connecteur lit le journal des modifications de PostgreSQL (WAL, décodage logique « pgoutput »)
et publie chaque INSERT / UPDATE / DELETE dans Kafka :
  pg.referentiel.stations, pg.referentiel.maintenance_tickets, pg.referentiel.subscribers
Au premier démarrage, il fait aussi un « snapshot » : il envoie toutes les lignes déjà présentes.

docker compose run --rm trips-tools /app/cdc/register_connector.py
"""
import json
import os
import sys
import time

import requests

CONNECT_URL = os.getenv("CONNECT_URL", "http://kafka-connect:8083")
NAME = "smartbike-postgres"

CONFIG = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": os.environ["POSTGRES_USER"],
    "database.password": os.environ["POSTGRES_PASSWORD"],
    "database.dbname": os.environ["POSTGRES_DB"],
    "topic.prefix": "pg",
    "schema.include.list": "referentiel",
    "table.include.list": "referentiel.stations,referentiel.maintenance_tickets,referentiel.subscribers",
    "slot.name": "smartbike_slot",
    "publication.name": "smartbike_publication",
    "publication.autocreate.mode": "filtered",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "double",
    "time.precision.mode": "connect",            # dates en millisecondes
    "tombstones.on.delete": "false",
    # Messages JSON simples (sans le schéma répété dans chaque message)
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    # Création des topics par Kafka Connect, avec rétention illimitée (rejeu Kappa)
    "topic.creation.default.replication.factor": "1",
    "topic.creation.default.partitions": "1",
    "topic.creation.default.retention.ms": "-1",
    # RGPD : exception pour les abonnés (données personnelles en clair) : 7 jours, pas de conservation
    # illimitée. Le lakehouse n'en garde qu'une version pseudonymisée ; PostgreSQL reste la source.
    "topic.creation.groups": "personnel",
    "topic.creation.personnel.include": "pg\\.referentiel\\.subscribers",
    "topic.creation.personnel.replication.factor": "1",
    "topic.creation.personnel.partitions": "1",
    "topic.creation.personnel.retention.ms": "604800000",
    "topic.creation.personnel.segment.ms": "86400000",
}


def main():
    for _ in range(60):                       # attendre que Kafka Connect soit prêt
        try:
            if requests.get(f"{CONNECT_URL}/connectors", timeout=5).ok:
                break
        except requests.RequestException:
            pass
        print("En attente de Kafka Connect...", flush=True)
        time.sleep(5)
    else:
        sys.exit("Kafka Connect ne répond pas")

    r = requests.put(f"{CONNECT_URL}/connectors/{NAME}/config", json=CONFIG, timeout=30)
    print(f"Connecteur {NAME} : HTTP {r.status_code}", flush=True)
    if not r.ok:
        sys.exit(r.text)
    time.sleep(5)
    status = requests.get(f"{CONNECT_URL}/connectors/{NAME}/status", timeout=10).json()
    print(json.dumps({"connecteur": status["connector"]["state"],
                      "taches": [t["state"] for t in status.get("tasks", [])]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
