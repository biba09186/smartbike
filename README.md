# SmartBike – anticipation de la disponibilité des vélos en libre-service

Plateforme décisionnelle Big Data (architecture **Kappa en médaillon** Bronze / Silver / Gold)
qui prédit l'état des stations Citi Bike (New York) à 30 minutes.

Binôme : Hiba Rami / Zineb Yaqine – EMSI 2026/2027.

## Prérequis

- Docker Desktop (WSL2), 16 Go de RAM, **≥ 40 Go d'espace disque libre**
- Fichier `.wslconfig` conseillé (`C:\Users\<vous>\.wslconfig`) :
  ```ini
  [wsl2]
  memory=12GB
  processors=6
  ```

## Démarrage

```bash
cp .env.example .env          # puis changer les mots de passe
docker compose --profile core up -d --build
```

| Service | Accès |
|---|---|
| Kafka UI | http://localhost:8085 |
| Spark UI (job Bronze) | http://localhost:4040 |
| Schema Registry | http://localhost:8081 |
| Kafka (depuis Windows) | `localhost:9094` |
| MinIO (API S3) | `localhost:9000` |

## Vérifier que les données arrivent

```bash
# Logs du producteur GBFS (2 500 stations / minute)
docker compose logs -f gbfs-producer

# Contenu de la table Bronze
docker compose exec spark-bronze /opt/spark/bin/spark-submit --master local[1] \
  --conf spark.ui.enabled=false /opt/smartbike/spark/tools/check_table.py bronze station_status

# Fichiers du lakehouse dans MinIO
docker compose exec minio mc ls -r local/lakehouse/bronze | head
```

## Jobs Spark : mode batch ou continu (même code)

Chaque job accepte `--once` : il traite tout ce qui est disponible puis s'arrête (trigger `availableNow`).
Sans `--once`, il tourne en continu. Le checkpoint rend les exécutions incrémentales.

```bash
# Silver station_status en mode batch
docker compose run --rm spark-job spark/silver/station_status_silver.py --once

# Tests unitaires des transformations
docker compose run --rm spark-tests

# Test de bout en bout : injecter des messages piégés puis vérifier Silver / quarantaine
docker compose exec -e RUN_ID=demo2 gbfs-producer python /app/ingestion/inject_test_messages.py
#   (attendre ~40 s que Bronze les ingère)
docker compose run --rm spark-job spark/silver/station_status_silver.py --once
docker compose run --rm spark-job spark/tools/check_injected.py demo2
```

> Sous Git Bash, préfixer ces commandes par `MSYS_NO_PATHCONV=1` (sinon les chemins `/app/...` sont déformés).
> Sous PowerShell, aucun préfixe n'est nécessaire.

## Tables du lakehouse

| Table | Contenu |
|---|---|
| `bronze/station_status` | messages GBFS bruts + `ingestion_ts`, `source`, position Kafka |
| `silver/station_status` | une ligne par (station, `last_reported_ts`), typée, partitionnée par `event_date` |
| `silver/station_status_quarantine` | lignes rejetées + `rejection_reasons` |
| `silver/quality_report` | un rapport par micro-batch : volumes, doublons, taux de rejet, raisons |

## Profils Docker Compose

| Profil | Contenu | Jalon |
|---|---|---|
| `core` | Kafka (KRaft), Schema Registry, Kafka UI, MinIO, producteur GBFS, Spark Bronze | J1 ✅ |
| `jobs` | jobs Spark à la demande (`spark-job`) et tests (`spark-tests`) | J2 ✅ |
| `cdc` | PostgreSQL, Kafka Connect + Debezium | J3 |
| `ml` | MLflow, Airflow | J5 |
| `viz` | Superset, Grafana, Prometheus | J6 |
| `gov` | OpenMetadata | J7 |

## Structure

```
ingestion/      producteurs Kafka (GBFS, rejeu des trajets, météo)
spark/common/   SparkSession Delta + MinIO
spark/bronze/   Kafka -> Bronze (brut, sans perte)
spark/silver/   nettoyage, déduplication, qualité, pseudonymisation
spark/gold/     schéma en étoile, cube, features
spark/ml/       entraînement et scoring MLlib
spark/tools/    utilitaires (inspection de tables)
cdc/            PostgreSQL + Debezium
airflow/dags/   orchestration
docker/         Dockerfiles
```

## Rejeu Kappa

Les topics ont une rétention illimitée (`retention.ms=-1`). Pour rejouer :
supprimer le checkpoint du job (`lakehouse/_checkpoints/<job>`) et la table cible, puis relancer le job :
il relit tout le topic depuis `earliest` avec le même code.

## Notes techniques

- Les données (Kafka, MinIO) sont dans des volumes Docker nommés, hors du dossier OneDrive.
- MinIO a retiré ses images officielles des registres publics en 2025 : on utilise l'archive
  `bitnamilegacy/minio` (API S3 complète, sans console web).
