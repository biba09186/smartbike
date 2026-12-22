"""Chaque dimanche (ou à la demande) : réentraîner les modèles et laisser MLflow décider du champion.

train.py ne promeut un nouveau modèle que s'il bat la persistance ET le champion actuel sur les mêmes
données de test ; la chaîne temps réel recharge alors le nouveau champion sans redémarrer.
Créé en pause : à activer dans l'interface quand assez de jours de relevés ont été collectés.
"""
from datetime import datetime, timedelta

from airflow import DAG
from smartbike_common import DEFAULT_ARGS, SparkJob

with DAG(
    dag_id="smartbike_reentrainement",
    description="Réentraînement hebdomadaire des modèles (stations + demande), suivi dans MLflow",
    schedule="0 5 * * 0",
    start_date=datetime(2026, 12, 20),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={**DEFAULT_ARGS, "retries": 0, "execution_timeout": timedelta(hours=3)},
    tags=["smartbike", "ml"],
) as dag:
    stations = SparkJob(task_id="modeles_stations", script="spark/ml/train.py", driver_memory="4g")
    demande = SparkJob(task_id="modele_demande", script="spark/ml/demand.py", driver_memory="4g")

    stations >> demande
