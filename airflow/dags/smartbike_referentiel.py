"""Toutes les heures : changements du référentiel PostgreSQL -> historique des stations (SCD2) -> dimensions Gold.

Debezium envoie déjà chaque changement dans Kafka ; ce DAG les fait descendre jusqu'à Gold, pour qu'une
nouvelle capacité de station soit prise en compte par les prédictions dans l'heure.
"""
from datetime import datetime, timedelta

from airflow import DAG
from smartbike_common import DEFAULT_ARGS, SparkJob

CDC_TOPICS = "pg.referentiel.stations,pg.referentiel.maintenance_tickets,pg.referentiel.subscribers"

with DAG(
    dag_id="smartbike_referentiel",
    description="CDC PostgreSQL -> Bronze -> SCD2 des stations -> dimensions Gold",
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
    dims = SparkJob(task_id="gold_dimensions", script="spark/gold/dimensions.py")

    bronze >> scd2 >> dims
