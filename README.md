# SmartBike – anticipation de la disponibilité des vélos en libre-service

Plateforme décisionnelle Big Data (architecture **Kappa en médaillon** Bronze / Silver / Gold)
qui prédit l'état des stations Citi Bike (New York) à 30 minutes.

Binôme : Hiba Rami / Zineb Yaqine – EMSI 2026/2027.

> **Nouveau sur le projet ?** Suivre le guide pas à pas : [docs/INSTALLATION.md](docs/INSTALLATION.md)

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
| `silver/dim_station_scd2` | historique des stations (SCD2) construit depuis les événements Debezium |
| `gold/dim_date`, `gold/dim_time` | calendrier 2026-2027 (week-end, fériés US) et 96 quarts d'heure |
| `gold/dim_station` | versions des stations (clé `station_sk`) + station inconnue (-1) |
| `gold/dim_weather_hour` | météo de chaque heure, classes pluie / température |
| `gold/fact_station_status_15min` | état de chaque station par quart d'heure : vélos, places, taux de remplissage, vide / pleine |
| `gold/fact_trips_hourly` | départs, arrivées et flux net de chaque station par heure |
| `gold/cube_disponibilite`, `gold/cube_trajets` | cubes Spark SQL (`GROUP BY CUBE`) |

## Couche Gold (schéma en étoile)

```bash
docker compose --profile jobs run --rm spark-job spark/gold/dimensions.py               # dimensions (à relancer en 1er)
docker compose --profile jobs run --rm spark-job spark/gold/fact_station_status.py --once
docker compose --profile jobs run --rm spark-job spark/gold/fact_trips.py --once
docker compose --profile jobs run --rm spark-job spark/gold/cube.py
```

Les faits lisent Silver en flux et recalculent uniquement les jours touchés (`replaceWhere`) :
rejouer un batch donne le même résultat. Toutes les clés date / heure sont en heure locale de New York.

## Machine learning (Spark MLlib + MLflow)

```bash
docker compose --profile ml up -d mlflow                                   # http://localhost:5000
docker compose --profile jobs run --rm spark-job spark/ml/train.py
```

Trois modèles à t+30 min : nombre de vélos (régression), station vide, station pleine (classification).
Découpage temporel avec purge de 30 min, validation croisée temporelle, comparaison à la baseline de
persistance, puis registre MLflow : un modèle devient `champion` s'il bat la persistance et le champion actuel.

### Modèle de demande (trajets de septembre)

```bash
docker compose --profile jobs run --rm spark-job spark/ml/demand.py
```

Départs et arrivées de chaque station l'heure suivante (grille complète station x heure, 1,37 M lignes).
Test sur la dernière semaine de septembre : RMSE 2,24 contre 3,16 pour la persistance (départs).

### Chaîne temps réel et scoring

```bash
docker compose --profile core --profile ml --profile live up -d
docker logs -f smartbike-pipeline-live-1
```

Toutes les 2 minutes : Silver -> Gold -> prédictions (`gold/predictions`), top 20 des stations à
rééquilibrer (`gold/rebalancing_top20`) et santé du modèle (`gold/model_health`, dérive).
Un nouveau champion MLflow est rechargé sans arrêter la chaîne.

## Tableau de bord métier

```bash
docker compose --profile viz up -d dashboard          # http://localhost:8050
```

- **Temps réel** : stations suivies, vides / pleines maintenant et prévues dans 30 min, carte des stations
  en tension, top 20 à rééquilibrer (cliquer une ligne centre la carte), évolution par quart d'heure,
  prédiction comparée à la réalité. Filtre par zone. Rafraîchi toutes les 60 s.
- **Analyse** : départs par heure (semaine / week-end), effet de la pluie, scores des modèles lus dans
  MLflow comparés aux baselines, cube de disponibilité.
- Mode clair / sombre (`/?theme=dark`), lien direct vers l'analyse (`/#analyse`).

Le serveur (FastAPI) lit les tables Gold directement dans MinIO avec delta-rs, sans Spark.

## Orchestration (Airflow)

```bash
docker compose --profile orchestration up -d airflow     # http://localhost:8080 (admin / AIRFLOW_ADMIN_PASSWORD du .env)
```

| DAG | Planning | Tâches |
|---|---|---|
| `smartbike_referentiel` | toutes les heures (h:15) | Bronze CDC → historique SCD2 des stations → dimensions Gold ; abonnés Silver → profil Gold |
| `smartbike_quotidien` | 3 h UTC | trajets Bronze → Silver → Gold, puis cube Spark SQL |
| `smartbike_reentrainement` | dimanche 5 h UTC (créé en pause) | modèles des stations, puis modèle de demande (MLflow choisit le champion) |
| `smartbike_rgpd_effacement` | à la demande (identifiant de l'abonné) | effacement complet d'un abonné (voir RGPD) |

Chaque tâche lance un conteneur `smartbike/spark` éphémère par le socket Docker (`DockerOperator`, code commun
dans `airflow/dags/smartbike_common.py`) : les mêmes scripts servent en continu et en planifié. Les secrets MinIO
passent en `private_environment` (jamais affichés). `SequentialExecutor` : une tâche Spark à la fois, pour la RAM.
La chaîne temps réel (`pipeline-live`) reste un service continu : une boucle de 2 minutes n'est pas un usage
adapté à un planificateur.

## Qualité des données (Great Expectations)

```bash
docker compose --profile quality run --rm quality      # rapport HTML : data/qualite/gx/uncommitted/data_docs/local_site/index.html
```

Deux niveaux :
- règles bloquantes **pendant** l'écriture de Silver (`spark/quality/rules.py`, lignes invalides en quarantaine) ;
- contrat vérifié **après** coup par Great Expectations (`quality/ge_validate.py`, 15 attentes) : unicité
  (station, relevé), bornes, **vélos ≤ capacité** du référentiel (99 %), météo plausible.

Lancé chaque nuit par le DAG `smartbike_quotidien`.

## Rejeu Kappa et tests de panne

`spark/tools/replay_test.py` relit un topic depuis l'offset 0 et compare avec Bronze. Résultat : 6,8 millions de
messages relus en 2 min, avec 0 perte, 0 doublon et 0 différence. Tests de panne (Spark tué, chaîne tuée en plein
cycle, Kafka arrêté 75 s) : [docs/TESTS_REJEU_PANNES.md](docs/TESTS_REJEU_PANNES.md).

## Intégration continue

`.github/workflows/ci.yml` : à chaque push, la CI valide la configuration Compose et la syntaxe Python, construit
l'image Spark et lance tous les tests Spark.

## RGPD (abonnés)

Détails, registre et preuves : [docs/RGPD.md](docs/RGPD.md).

- Pseudonymisation **à l'entrée de Bronze** (`spark/rgpd/pseudo.py`) : noms, e-mails et téléphones n'entrent jamais
  dans le lakehouse ; id → SHA-256(`RGPD_SECRET`, id), âge → tranche, domicile → carreau de 5 km.
- Silver `subscribers` : état actuel seulement ; Gold `subscribers_profile` : comptages k-anonymes (k = 5).
- Topic Kafka des abonnés limité à 7 jours.
- Droit à l'effacement : DAG `smartbike_rgpd_effacement` (PostgreSQL → Bronze → Silver → DELETE + VACUUM, preuve
  qu'aucun ancien fichier ne subsiste, registre des demandes sans donnée personnelle).

```bash
docker compose --profile jobs run --rm trips-tools /app/ingestion/rgpd_erase.py pick   # un abonné pour la démo
docker compose --profile jobs run --rm spark-job spark/rgpd/lakehouse.py audit
```

## Surveillance technique (Prometheus + Grafana)

```bash
docker compose --profile viz up -d --build dashboard prometheus grafana
```

- **Grafana** : http://localhost:3000 (lecture sans compte ; compte `admin`, mot de passe `GRAFANA_ADMIN_PASSWORD` du `.env`).
  Le tableau « SmartBike — Surveillance de la plateforme » s'ouvre directement.
- **Prometheus** : http://localhost:9090 ; il relève `http://dashboard:8050/metrics` toutes les 30 s (code : `dashboard/metrics.py`).

| Indicateur | Calcul |
|---|---|
| Débit Kafka | `rate()` de la dernière position (offset) de chaque topic |
| Retard (lag) de Bronze | dernière position Kafka − position du dernier batch terminé, lue dans le checkpoint Spark |
| Latence de bout en bout | écriture de la dernière prédiction − relevé le plus récent qu'elle contient (exigence < 120 s) |
| Taux de rejet | dernier batch de `silver/quality_report` |
| Stations en alerte, erreur du modèle, dérive | `gold/predictions` et `gold/model_health` |

Spark Structured Streaming garde ses positions dans son checkpoint, pas dans Kafka : un exporteur standard
(kafka-exporter) ne verrait pas son retard, d'où ce petit exporteur maison.

## Profils Docker Compose

| Profil | Contenu | Jalon |
|---|---|---|
| `core` | Kafka (KRaft), Schema Registry, Kafka UI, MinIO, producteur GBFS, Spark Bronze | J1 ✅ |
| `jobs` | jobs Spark à la demande (`spark-job`) et tests (`spark-tests`) | J2 ✅ |
| `cdc` | PostgreSQL, Kafka Connect + Debezium | J3 ✅ |
| `ml` | MLflow | J5 ✅ |
| `live` | chaîne temps réel : Silver, Gold, scoring en continu | J5 ✅ |
| `viz` | tableau de bord métier (`dashboard`), Prometheus, Grafana | J6 ✅ |
| `orchestration` | Airflow | J7 ✅ |
| `quality` | Great Expectations (à la demande) | J7 ✅ |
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
