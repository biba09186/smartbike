"""Brique commune des DAG SmartBike : lancer un job Spark du projet dans un conteneur éphémère.

Airflow ne fait pas tourner Spark lui-même : chaque tâche démarre un conteneur `smartbike/spark`
(le même que `docker compose run spark-job`), attend sa fin, garde ses logs, puis le supprime.
Le code Spark n'est donc écrit qu'une fois, et le même script sert au mode continu et au mode planifié.
"""
import os
import socket
from datetime import timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

SPARK_IMAGE = "smartbike/spark:3.5.3"
NETWORK = "smartbike_default"
CODE_IN_AIRFLOW = "/opt/smartbike/spark"      # le dossier ./spark est aussi monté dans Airflow

DEFAULT_ARGS = {
    "owner": "smartbike",
    "retries": 2,                              # ex. conflit d'écriture Delta avec la chaîne temps réel
    "retry_delay": timedelta(minutes=3),
}


def host_spark_dir() -> str:
    """Chemin du dossier ./spark sur la machine hôte (ex. C:\\Users\\...\\spark).

    Docker a besoin du chemin de l'HÔTE pour monter le code dans le conteneur Spark. Plutôt que de
    l'écrire en dur (il change d'un PC à l'autre), on demande à Docker d'où vient notre propre montage.
    """
    import docker
    me = docker.from_env().containers.get(socket.gethostname())
    for m in me.attrs["Mounts"]:
        if m["Destination"] == CODE_IN_AIRFLOW:
            return m["Source"]
    raise RuntimeError(f"{CODE_IN_AIRFLOW} n'est pas monté dans le conteneur Airflow")


class SparkJob(DockerOperator):
    """Un script du dossier spark/ lancé avec spark-submit, sur le réseau Docker du projet."""

    def __init__(self, script: str, args=(), driver_memory="3g", **kw):
        super().__init__(
            image=SPARK_IMAGE,
            command=["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", driver_memory,
                     f"/opt/smartbike/{script}", *args],
            entrypoint=[],
            working_dir="/opt/smartbike",
            network_mode=NETWORK,
            docker_url="unix://var/run/docker.sock",
            environment={
                "KAFKA_BOOTSTRAP": "kafka:9092",
                "MINIO_ENDPOINT": "http://minio:9000",
                "LAKEHOUSE_BUCKET": os.getenv("LAKEHOUSE_BUCKET", "lakehouse"),
                "MLFLOW_TRACKING_URI": "http://mlflow:5000",
                "PYTHONPATH": "/opt/smartbike",
            },
            # secrets : transmis au conteneur mais jamais affichés dans l'interface Airflow
            private_environment={k: os.environ[k] for k in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")},
            auto_remove="success",
            mount_tmp_dir=False,                   # sous Docker Desktop, le dossier temporaire d'Airflow n'existe pas côté hôte
            **kw,
        )

    def pre_execute(self, context):
        # résolu juste avant l'exécution (et pas à chaque lecture du DAG)
        self.mounts = [Mount(target="/opt/smartbike/spark", source=host_spark_dir(), type="bind", read_only=True)]
        return super().pre_execute(context)
