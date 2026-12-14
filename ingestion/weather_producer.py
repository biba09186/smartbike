"""Producteur météo Open-Meteo -> Kafka (topic `weather`), une mesure par heure pour New York.

Deux modes (même format de message, même code Spark ensuite -> principe Kappa) :
  --history DEBUT FIN : historique horaire (API archive), ex. tout septembre 2026 ;
  --live              : toutes les heures, les dernières heures observées (API forecast).

Heures en heure LOCALE de New York (comme les trajets Citi Bike), pour pouvoir les joindre.
Gratuit, sans clé d'API : https://open-meteo.com

  docker compose run --rm trips-tools /app/ingestion/weather_producer.py --history 2026-09-01 2026-09-30
"""
import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

LAT, LON = 40.7484, -73.9857            # Midtown Manhattan, centre du réseau Citi Bike
TZ = "America/New_York"
VARS = ["temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m",
        "relative_humidity_2m", "weather_code"]
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
TOPIC = os.getenv("WEATHER_TOPIC", "weather")
PAST_DAYS = 14      # comble les trous après un arrêt du PC (Silver déduplique par heure)


def fetch(url: str, params: dict) -> dict:
    backoff = 2
    while True:
        try:
            r = requests.get(url, params=params, timeout=30)
            r.raise_for_status()
            return r.json()
        except (requests.RequestException, ValueError) as e:
            print(f"API météo indisponible ({e}), nouvel essai dans {backoff}s", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 300)


def to_messages(data: dict, api: str, only_past: bool = False) -> list[dict]:
    h = data["hourly"]
    fetched_at = datetime.now(timezone.utc).isoformat()
    # « maintenant » à New York (décalage fourni par l'API) : le conteneur, lui, est en UTC.
    # Sans cela, 4 à 5 heures de PRÉVISIONS passeraient pour des observations.
    now_local = (datetime.now(timezone.utc) + timedelta(seconds=data.get("utc_offset_seconds", 0))
                 ).strftime("%Y-%m-%dT%H:%M")
    msgs = []
    for i, ts in enumerate(h["time"]):
        if only_past and ts > now_local:
            continue
        m = {"observation_time": ts, "timezone": data.get("timezone", TZ),
             "latitude": data.get("latitude"), "longitude": data.get("longitude"),
             "api": api, "fetched_at": fetched_at}
        m.update({v: h[v][i] for v in VARS})
        msgs.append(m)
    return msgs


def publish(producer: Producer, msgs: list[dict]) -> None:
    for m in msgs:
        producer.produce(TOPIC, key=b"nyc", value=json.dumps(m).encode())
    producer.flush(30)


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--history", nargs=2, metavar=("DEBUT", "FIN"), help="AAAA-MM-JJ AAAA-MM-JJ")
    g.add_argument("--live", action="store_true")
    ap.add_argument("--interval", type=int, default=3600, help="secondes entre 2 appels (mode live)")
    args = ap.parse_args()

    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "client.id": "weather-producer", "enable.idempotence": True})
    base = {"latitude": LAT, "longitude": LON, "hourly": ",".join(VARS), "timezone": TZ}

    if args.history:
        start, end = args.history
        data = fetch(ARCHIVE_URL, {**base, "start_date": start, "end_date": end})
        msgs = to_messages(data, "archive")
        publish(producer, msgs)
        print(f"Historique {start} -> {end} : {len(msgs)} heures publiées dans '{TOPIC}'", flush=True)
        return

    while True:  # mode live
        data = fetch(FORECAST_URL, {**base, "past_days": PAST_DAYS, "forecast_days": 1})
        msgs = to_messages(data, "forecast", only_past=True)
        publish(producer, msgs)
        print(f"{datetime.now():%Y-%m-%d %H:%M} : {len(msgs)} heures observées publiées "
              f"(dernière : {msgs[-1]['observation_time'] if msgs else '-'})", flush=True)
        time.sleep(args.interval)


if __name__ == "__main__":
    main()
