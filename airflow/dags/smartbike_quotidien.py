"""Chaque nuit : trajets (Bronze -> Silver -> Gold), recalcul du cube d'analyse et contrôle qualité
Great Expectations de la couche Silver.

Les relevés de stations et la météo sont traités en continu par la chaîne temps réel ;
ici, seulement les traitements « lourds » qui n'ont pas besoin d'être faits toutes les 2 minutes.
"""
from datetime import datetime, timedelta

from airflow import DAG
from smartbike_common import DEFAULT_ARGS, QualityCheck, SparkJob

with DAG(
    dag_id="smartbike_quotidien",
    description="Trajets Bronze -> Silver -> Gold, puis cube Spark SQL",
    schedule="0 3 * * *",                       # 3 h UTC = 22 h à New York, après la journée
    start_date=datetime(2026, 12, 22),
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "execution_timeout": timedelta(hours=2)},
    tags=["smartbike", "batch"],
) as dag:
    bronze = SparkJob(task_id="bronze_trajets", script="spark/bronze/kafka_to_bronze.py",
                      args=["--topic", "trips", "--table", "trips", "--source", "citibike_trips", "--once"])
    silver = SparkJob(task_id="silver_trajets", script="spark/silver/trips_silver.py", args=["--once"])
    gold = SparkJob(task_id="gold_fait_trajets", script="spark/gold/fact_trips.py", args=["--once"])
    cube = SparkJob(task_id="gold_cube", script="spark/gold/cube.py")
    qualite = QualityCheck(task_id="controle_qualite_great_expectations")

    bronze >> silver >> gold >> cube
    silver >> qualite
