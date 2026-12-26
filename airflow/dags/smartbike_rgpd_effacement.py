"""Droit à l'effacement (RGPD, art. 17), lancé à la main avec l'identifiant de l'abonné.

  1. pseudonyme          : calcule la clé SHA-256(secret | id) qui désigne l'abonné dans le lakehouse
  2. supprimer_postgres  : supprime l'abonné de la base de référence + registre des demandes (sans donnée personnelle)
  3. bronze_cdc          : récupère la suppression publiée par Debezium
  4. silver_abonnes      : applique la suppression à la table Silver
  5. effacer_lakehouse   : supprime toutes ses lignes de Bronze et Silver, puis détruit les anciens fichiers (VACUUM)
  6. cloturer_demande    : date de fin dans le registre

Kafka : le topic des abonnés est limité à 7 jours de rétention ; les messages de l'abonné y
disparaissent au plus tard 8 jours après la demande (délai légal : 1 mois).
Déclenchement : Airflow > smartbike_rgpd_effacement > ▶ « Trigger DAG w/ config » > subscriber_id.
"""
import hashlib
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from smartbike_common import DEFAULT_ARGS, PythonTool, SparkJob

CDC_TOPICS = "pg.referentiel.stations,pg.referentiel.maintenance_tickets,pg.referentiel.subscribers"
KEY = "{{ ti.xcom_pull(task_ids='pseudonyme') }}"


def pseudonyme(params):
    sid = params["subscriber_id"].strip()
    return hashlib.sha256(f"{os.environ['RGPD_SECRET']}|{sid}".encode()).hexdigest()


with DAG(
    dag_id="smartbike_rgpd_effacement",
    description="Droit à l'effacement d'un abonné : PostgreSQL, Bronze, Silver, destruction des fichiers",
    schedule=None,
    start_date=datetime(2026, 12, 22),
    catchup=False,
    max_active_runs=1,
    params={"subscriber_id": Param("", type="string", minLength=36, maxLength=36,
                                   description="Identifiant (UUID) de l'abonné qui demande l'effacement")},
    default_args={**DEFAULT_ARGS, "retries": 0, "execution_timeout": timedelta(minutes=30)},
    tags=["smartbike", "rgpd"],
) as dag:
    cle = PythonOperator(task_id="pseudonyme", python_callable=pseudonyme)
    pg = PythonTool(task_id="supprimer_postgres", script="rgpd_erase.py",
                    args=["erase", "{{ params.subscriber_id }}"])
    bronze = SparkJob(task_id="bronze_cdc", script="spark/bronze/kafka_to_bronze.py",
                      args=["--topic", CDC_TOPICS, "--table", "referentiel_cdc", "--source", "postgres_cdc", "--once"])
    silver = SparkJob(task_id="silver_abonnes", script="spark/silver/subscribers_silver.py", args=["--once"])
    # Tous les lecteurs de bronze/referentiel_cdc doivent être à jour AVANT le VACUUM :
    # sinon un flux en retard chercherait plus tard des fichiers supprimés définitivement.
    stations = SparkJob(task_id="silver_historique_stations", script="spark/silver/stations_scd2.py", args=["--once"])
    effacer = SparkJob(task_id="effacer_lakehouse", script="spark/rgpd/lakehouse.py",
                       args=["erase", "--subscriber-key", KEY])
    cloture = PythonTool(task_id="cloturer_demande", script="rgpd_erase.py", args=["done", KEY])

    cle >> pg >> bronze >> [silver, stations] >> effacer >> cloture
