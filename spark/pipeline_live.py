"""Chaîne temps réel : Bronze -> Silver -> Gold -> prédictions, en boucle, dans UN seul processus Spark.

  docker compose --profile live up -d pipeline-live          (lancé avec la plateforme)
  docker compose logs -f pipeline-live

Chaque cycle (par défaut toutes les 2 minutes) exécute en mode incrémental (availableNow) :
  silver station_status -> gold fact_station_status_15min -> scoring + top 20 + santé du modèle.
Toutes les 30 minutes : météo (Bronze, Silver) et dimensions, pour avoir la météo de l'heure passée.

Ce sont exactement les mêmes jobs que ceux lancés à la main : chacun reprend à son checkpoint,
donc un cycle interrompu (panne, redémarrage) est simplement rejoué au cycle suivant.
Garder une seule SparkSession évite de payer ~20 s de démarrage à chaque étape (latence < 2 min).
"""
import argparse
import runpy
import sys
import time
import traceback
from datetime import datetime, timezone

from spark.common.spark_session import get_spark

FAST = [
    ("spark/silver/station_status_silver.py", ["--once"]),
    ("spark/gold/fact_station_status.py", ["--once"]),
]
SLOW = [
    ("spark/bronze/kafka_to_bronze.py", ["--topic", "weather", "--table", "weather", "--source", "open_meteo", "--once"]),
    ("spark/silver/weather_silver.py", ["--once"]),
    ("spark/gold/dimensions.py", []),
]


def step(path, args):
    t = time.time()
    sys.argv = [path, *args]
    runpy.run_path(path, run_name="__main__")
    return time.time() - t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=int, default=120, help="secondes entre deux cycles")
    ap.add_argument("--slow-every", type=int, default=1800, help="secondes entre deux mises à jour météo")
    args = ap.parse_args()

    spark = get_spark("pipeline_live")
    from spark.ml import score               # importé après la session (même SparkSession partagée)
    last_slow = 0.0
    while True:
        start = time.time()
        try:
            if start - last_slow >= args.slow_every:
                for path, a in SLOW:
                    step(path, a)
                last_slow = start
            durations = {p.split("/")[-1]: round(step(p, a)) for p, a in FAST}
            t = time.time()
            score.run(spark)
            durations["score"] = round(time.time() - t)
            print(f"[live] {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC cycle terminé en "
                  f"{round(time.time() - start)} s {durations}", flush=True)
        except Exception:                      # une erreur ne doit pas arrêter la chaîne : on réessaie
            traceback.print_exc()
            print("[live] cycle en échec, nouvel essai au prochain cycle", flush=True)
        time.sleep(max(5, args.interval - (time.time() - start)))


if __name__ == "__main__":
    main()
