"""Remplit la base PostgreSQL de l'opérateur (schéma referentiel).

1. STATIONS : les vraies stations Citi Bike (flux GBFS station_information) :
   nom, capacité, position, région, zone. Relancer le script met à jour les stations qui ont
   changé (ex. nouvelle capacité) => Debezium capte ces changements.
2. ABONNÉS : faux abonnés générés avec Faker (uniquement si la table est vide).
3. TICKETS DE MAINTENANCE : faux tickets (uniquement si la table est vide).

docker compose run --rm trips-tools /app/ingestion/seed_referential.py
"""
import os
import random
import uuid
from datetime import date, datetime, timedelta, timezone

import psycopg
import requests
from faker import Faker

INFO_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"
REGIONS_URL = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/system_regions.json"
N_SUBSCRIBERS = int(os.getenv("N_SUBSCRIBERS", "5000"))
N_TICKETS = int(os.getenv("N_TICKETS", "300"))


def connect():
    return psycopg.connect(host=os.getenv("POSTGRES_HOST", "postgres"), port=5432,
                           dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                           password=os.environ["POSTGRES_PASSWORD"])


def zone_of(lat, lon) -> str | None:
    """Généralisation de la position : case d'environ 1 km (0,01 degré)."""
    if lat is None or lon is None:
        return None
    return f"Z_{lat:.2f}_{lon:.2f}"


def load_stations(cur) -> list[str]:
    regions = {r["region_id"]: r["name"]
               for r in requests.get(REGIONS_URL, timeout=30).json()["data"]["regions"]}
    stations = requests.get(INFO_URL, timeout=30).json()["data"]["stations"]
    rows = [(s["station_id"], s.get("short_name"), s["name"], int(s.get("capacity") or 0),
             s.get("lat"), s.get("lon"), regions.get(s.get("region_id")), zone_of(s.get("lat"), s.get("lon")))
            for s in stations]
    # Insertion, ou mise à jour SEULEMENT si quelque chose a changé (sinon pas d'événement CDC inutile)
    cur.executemany("""
        INSERT INTO referentiel.stations (station_id, short_name, name, capacity, lat, lon, region, zone)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (station_id) DO UPDATE SET
            short_name = EXCLUDED.short_name, name = EXCLUDED.name, capacity = EXCLUDED.capacity,
            lat = EXCLUDED.lat, lon = EXCLUDED.lon, region = EXCLUDED.region, zone = EXCLUDED.zone,
            is_active = TRUE
        WHERE (referentiel.stations.short_name, referentiel.stations.name, referentiel.stations.capacity,
               referentiel.stations.lat, referentiel.stations.lon, referentiel.stations.region,
               referentiel.stations.is_active)
              IS DISTINCT FROM
              (EXCLUDED.short_name, EXCLUDED.name, EXCLUDED.capacity, EXCLUDED.lat, EXCLUDED.lon,
               EXCLUDED.region, TRUE)
    """, rows)
    print(f"Stations : {len(rows)} stations Citi Bike synchronisées", flush=True)
    return [r[0] for r in rows]


def seed_subscribers(cur) -> None:
    cur.execute("SELECT count(*) FROM referentiel.subscribers")
    if cur.fetchone()[0] > 0:
        print("Abonnés : déjà présents, rien à faire", flush=True)
        return
    fake = Faker("en_US")
    Faker.seed(42)
    random.seed(42)
    rows = []
    for _ in range(N_SUBSCRIBERS):
        first, last = fake.first_name(), fake.last_name()
        rows.append((
            str(uuid.UUID(int=random.getrandbits(128))), first, last,
            f"{first}.{last}.{random.randint(1, 99999)}@example.com".lower(),
            fake.numerify("+1-###-###-####"), random.randint(1950, 2008),
            round(random.uniform(40.63, 40.85), 6), round(random.uniform(-74.02, -73.86), 6),
            random.choices(["annuel", "mensuel", "pass_jour"], [0.6, 0.3, 0.1])[0],
            random.random() < 0.35,
            date(2020, 1, 1) + timedelta(days=random.randint(0, 2400)),
        ))
    cur.executemany("""
        INSERT INTO referentiel.subscribers (subscriber_id, first_name, last_name, email, phone,
            birth_year, home_lat, home_lon, plan, consent_marketing, signup_date)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""", rows)
    print(f"Abonnés : {len(rows)} faux abonnés générés (Faker)", flush=True)


def seed_tickets(cur, station_ids: list[str]) -> None:
    cur.execute("SELECT count(*) FROM referentiel.maintenance_tickets")
    if cur.fetchone()[0] > 0:
        print("Tickets : déjà présents, rien à faire", flush=True)
        return
    random.seed(7)
    kinds = ["borne_cassee", "ecran_hors_service", "nettoyage", "velo_bloque", "paiement_en_panne"]
    now = datetime.now(timezone.utc)
    rows = []
    for _ in range(N_TICKETS):
        opened = now - timedelta(days=random.uniform(0, 90))
        status = random.choices(["ferme", "en_cours", "ouvert"], [0.7, 0.15, 0.15])[0]
        closed = opened + timedelta(hours=random.uniform(1, 72)) if status == "ferme" else None
        rows.append((random.choice(station_ids), random.choice(kinds), status, opened, closed))
    cur.executemany("""
        INSERT INTO referentiel.maintenance_tickets (station_id, kind, status, opened_at, closed_at)
        VALUES (%s, %s, %s, %s, %s)""", rows)
    print(f"Tickets : {len(rows)} tickets de maintenance générés", flush=True)


def main():
    with connect() as conn, conn.cursor() as cur:
        ids = load_stations(cur)
        seed_subscribers(cur)
        seed_tickets(cur, ids)
        conn.commit()
        for t in ["stations", "maintenance_tickets", "subscribers"]:
            cur.execute(f"SELECT count(*) FROM referentiel.{t}")
            print(f"  referentiel.{t} : {cur.fetchone()[0]} lignes", flush=True)


if __name__ == "__main__":
    main()
