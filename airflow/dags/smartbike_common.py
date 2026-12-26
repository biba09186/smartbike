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
TOOLS_IMAGE = "smartbike/python-tools:1.0"

DEFAULT_ARGS = {
    "owner": "smartbike",
    "retries": 2,                              # ex. conflit d'écriture Delta avec la chaîne temps réel
    "retry_delay": timedelta(minutes=3),
}


def host_dir(mounted_at: str) -> str:
    """Chemin sur la machine hôte d'un dossier du projet monté dans Airflow (ex. C:\\Users\\...\\spark).

    Docker a besoin du chemin de l'HÔTE pour monter le code dans le conteneur Spark. Plutôt que de
    l'écrire en dur (il change d'un PC à l'autre), on demande à Docker d'où vient notre propre montage.
    """
    import docker
    me = docker.from_env().containers.get(socket.gethostname())
    for m in me.attrs["Mounts"]:
        if m["Destination"] == mounted_at:
            return m["Source"]
    raise RuntimeError(f"{mounted_at} n'est pas monté dans le conteneur Airflow")


def secrets(*names) -> dict:
    """Secrets transmis au conteneur de la tâche mais jamais affichés dans l'interface Airflow."""
    return {k: os.environ[k] for k in names if os.getenv(k)}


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
            private_environment=secrets("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD", "RGPD_SECRET"),
            auto_remove="success",
            mount_tmp_dir=False,                   # sous Docker Desktop, le dossier temporaire d'Airflow n'existe pas côté hôte
            **kw,
        )

    def pre_execute(self, context):
        # résolu juste avant l'exécution (et pas à chaque lecture du DAG)
        self.mounts = [Mount(target="/opt/smartbike/spark", source=host_dir("/opt/smartbike/spark"), type="bind", read_only=True)]
        return super().pre_execute(context)


class PythonTool(DockerOperator):
    """Un script du dossier ingestion/ (image python-tools), ex. accès à PostgreSQL."""

    def __init__(self, script: str, args=(), **kw):
        super().__init__(
            image=TOOLS_IMAGE,
            command=[f"/app/ingestion/{script}", *args],
            entrypoint=["python", "-u"],
            working_dir="/app/ingestion",
            network_mode=NETWORK,
            docker_url="unix://var/run/docker.sock",
            private_environment=secrets("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "RGPD_SECRET"),
            auto_remove="success",
            mount_tmp_dir=False,
            **kw,
        )

    def pre_execute(self, context):
        self.mounts = [Mount(target="/app/ingestion", source=host_dir("/opt/smartbike/ingestion"),
                             type="bind", read_only=True)]
        return super().pre_execute(context)


class QualityCheck(DockerOperator):
    """Contrôle Great Expectations de la couche Silver (image smartbike/quality, script intégré)."""

    def __init__(self, **kw):
        super().__init__(
            image="smartbike/quality:1.0",
            network_mode=NETWORK,
            docker_url="unix://var/run/docker.sock",
            environment={"MINIO_ENDPOINT": "http://minio:9000", "GX_ANALYTICS_ENABLED": "False",
                         "LAKEHOUSE_BUCKET": os.getenv("LAKEHOUSE_BUCKET", "lakehouse")},
            private_environment=secrets("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD"),
            auto_remove="success",
            mount_tmp_dir=False,
            **kw,
        )
