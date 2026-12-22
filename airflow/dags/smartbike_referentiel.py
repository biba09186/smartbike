"""Toutes les heures : changements du référentiel PostgreSQL -> historique des stations (SCD2) -> dimensions Gold,
et état actuel des abonnés (pseudonymisés dès Bronze, voir spark/rgpd/pseudo.py).

Debezium envoie déjà chaque changement dans Kafka ; ce DAG les fait descendre jusqu'à Gold, pour qu'une
nouvelle capacité de station soit prise en compte par les prédictions dans l'heure.
"""
from datetime import datetime, timedelta

from airflow import DAG
from smartbike_common import DEFAULT_ARGS, SparkJob

CDC_TOPICS = "pg.referentiel.stations,pg.referentiel.maintenance_tickets,pg.referentiel.subscribers"

with DAG(
    dag_id="smartbike_referentiel",
    description="CDC PostgreSQL -> Bronze -> SCD2 des stations -> dimensions Gold ; abonnés pseudonymisés",
    schedule="15 * * * *",
    start_date=datetime(2026, 12, 22),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "execution_timeout": timedelta(minutes=30)},
    tags=["smartbike", "cdc"],
) as dag:
    bronze = SparkJob(task_id="bronze_cdc", script="spark/bronze/kafka_to_bronze.py",
                      args=["--topic", CDC_TOPICS, "--table", "referentiel_cdc", "--source", "postgres_cdc", "--once"])
    scd2 = SparkJob(task_id="silver_historique_stations", script="spark/silver/stations_scd2.py", args=["--once"])
    abonnes = SparkJob(task_id="silver_abonnes", script="spark/silver/subscribers_silver.py", args=["--once"])
    profil = SparkJob(task_id="gold_profil_abonnes", script="spark/gold/subscribers_profile.py")
    dims = SparkJob(task_id="gold_dimensions", script="spark/gold/dimensions.py")

    bronze >> [scd2, abonnes]
    scd2 >> dims
    abonnes >> profil
