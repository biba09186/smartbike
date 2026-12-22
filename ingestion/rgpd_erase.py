"""Droit à l'effacement (RGPD, article 17) : côté base de référence PostgreSQL.

  pick                : affiche un abonné au hasard (pour la démonstration)
  erase <subscriber_id> : supprime l'abonné de PostgreSQL et enregistre la demande dans un registre
                        SANS donnée personnelle (seulement son pseudonyme et la date)

Debezium transmet la suppression à Kafka ; la suite (Bronze, Silver, destruction des fichiers) est
faite par le DAG Airflow « smartbike_rgpd_effacement » ou par spark/rgpd/lakehouse.py erase.

docker compose --profile jobs run --rm trips-tools /app/ingestion/rgpd_erase.py pick
"""
import hashlib
import os
import sys

from seed_referential import connect

REGISTER = """CREATE TABLE IF NOT EXISTS referentiel.erasure_requests (
    request_id     serial PRIMARY KEY,
    subscriber_key text NOT NULL,              -- pseudonyme : jamais l'identifiant en clair
    requested_at   timestamptz NOT NULL DEFAULT now(),
    lakehouse_done_at timestamptz              -- rempli quand Bronze et Silver sont nettoyés
)"""


def pseudonym(subscriber_id: str) -> str:
    """Identique à spark/rgpd/pseudo.py : SHA-256(secret | identifiant)."""
    key = os.getenv("RGPD_SECRET", "")
    if len(key) < 16:
        sys.exit("RGPD_SECRET manquant ou trop court dans .env")
    return hashlib.sha256(f"{key}|{subscriber_id}".encode()).hexdigest()


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    action = sys.argv[1]
    with connect() as conn, conn.cursor() as cur:
        cur.execute(REGISTER)
        if action == "pick":
            cur.execute("SELECT subscriber_id, first_name, last_name, plan FROM referentiel.subscribers "
                        "ORDER BY random() LIMIT 1")
            sid, first, last, plan = cur.fetchone()
            print(f"Abonné choisi : {first} {last} (formule {plan})\nsubscriber_id = {sid}")
        elif action == "erase" and len(sys.argv) == 3:
            sid = sys.argv[2]
            key = pseudonym(sid)
            cur.execute("DELETE FROM referentiel.subscribers WHERE subscriber_id = %s", (sid,))
            if cur.rowcount == 0:
                sys.exit(f"Aucun abonné {sid} dans la base")
            cur.execute("INSERT INTO referentiel.erasure_requests (subscriber_key) VALUES (%s) RETURNING request_id",
                        (key,))
            print(f"Abonné supprimé de PostgreSQL. Demande n°{cur.fetchone()[0]} enregistrée.")
            print(f"subscriber_key = {key}")
        elif action == "done" and len(sys.argv) == 3:
            cur.execute("UPDATE referentiel.erasure_requests SET lakehouse_done_at = now() "
                        "WHERE subscriber_key = %s AND lakehouse_done_at IS NULL", (sys.argv[2],))
            print(f"{cur.rowcount} demande(s) clôturée(s)")
        else:
            sys.exit(__doc__)
        conn.commit()


if __name__ == "__main__":
    main()
