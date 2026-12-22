# Installer SmartBike sur un nouveau PC (Windows)

Le dépôt contient **le code, pas les données** : les données sont téléchargées et recalculées
sur chaque PC en suivant ce guide. Toutes les commandes se lancent dans **PowerShell**,
à la racine du projet, une par une.

## 1. Avant de commencer

- [Git](https://git-scm.com/download/win) et [Docker Desktop](https://www.docker.com/products/docker-desktop/) installés
- Docker Desktop **lancé** (attendre « Engine running »)
- 16 Go de RAM et **40 Go libres** sur le disque
- Les autres projets Docker arrêtés (sinon les ports peuvent être déjà pris)

## 2. Récupérer le projet

```powershell
git clone https://github.com/biba09186/smartbike.git
cd smartbike
Copy-Item .env.example .env
```

Le fichier `.env` contient les mots de passe **locaux**. Ouvrir `.env` et remplacer les deux
`change-me-please` (8 caractères minimum) **avant** le premier démarrage. Ce fichier ne doit jamais
être envoyé sur GitHub.

Remplacer aussi les valeurs `choisir-un-mot-de-passe` (Grafana, Airflow) et `RGPD_SECRET` par une longue
chaîne aléatoire (au moins 16 caractères), par exemple :

```powershell
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

`RGPD_SECRET` sert à pseudonymiser les abonnés ; ne plus la changer ensuite, sinon les pseudonymes changent.

## 3. Démarrer la plateforme

```powershell
docker compose --profile core build
docker compose --profile core --profile cdc up -d
docker compose --profile core --profile cdc ps
```

La première fois, Docker télécharge plusieurs Go. À la fin, tous les services doivent être `Up`
(`kafka-init` s'arrête tout seul, c'est normal). Kafka UI : http://localhost:8085

La collecte des stations démarre immédiatement : 2 500 stations par minute dans le topic `station_status`.

Vérifier que le code fonctionne (tous les tests doivent passer) :

```powershell
docker compose --profile jobs run --rm spark-tests
```

## 4. Charger les données

### Stations (PostgreSQL + Debezium)

```powershell
docker compose --profile jobs run --rm trips-tools /app/ingestion/seed_referential.py
docker compose --profile jobs run --rm trips-tools /app/cdc/register_connector.py
docker compose --profile jobs run --rm spark-job spark/bronze/kafka_to_bronze.py --topic pg.referentiel.stations,pg.referentiel.maintenance_tickets,pg.referentiel.subscribers --table referentiel_cdc --source postgres_cdc --once
docker compose --profile jobs run --rm spark-job spark/silver/stations_scd2.py --once
```

La deuxième commande doit afficher `RUNNING`. En cas d'erreur, attendre une minute et la relancer.

### Trajets de septembre 2026 (environ 5 millions, étape longue)

```powershell
docker compose --profile jobs run --rm trips-tools /app/ingestion/download_trips.py --months 2026-09
docker compose --profile jobs run --rm trips-tools /app/ingestion/trips_replay.py --months 2026-09
docker compose --profile jobs run --rm spark-job spark/bronze/kafka_to_bronze.py --topic trips --table trips --source citibike_trips --once
docker compose --profile jobs run --rm spark-job spark/silver/trips_silver.py --once
```

Ne lancer `trips_replay.py` qu'**une seule fois** : chaque lancement renvoie tous les trajets dans Kafka.

### Météo

```powershell
docker compose --profile jobs run --rm trips-tools /app/ingestion/weather_producer.py --history 2026-09-01 2026-09-30
docker compose --profile jobs run --rm spark-job spark/bronze/kafka_to_bronze.py --topic weather --table weather --source open_meteo --once
docker compose --profile jobs run --rm spark-job spark/silver/weather_silver.py --once
```

## 5. Calculer Silver, Gold et le cube

```powershell
docker compose --profile jobs run --rm spark-job spark/silver/station_status_silver.py --once
docker compose --profile jobs run --rm spark-job spark/gold/dimensions.py
docker compose --profile jobs run --rm spark-job spark/gold/fact_station_status.py --once
docker compose --profile jobs run --rm spark-job spark/gold/fact_trips.py --once
docker compose --profile jobs run --rm spark-job spark/gold/cube.py
```

## 6. Entraîner les modèles

À faire seulement après **plusieurs heures de collecte** (idéalement une journée ou plus) : le modèle
compare l'état d'une station à son état 30 minutes plus tard. Relancer d'abord les étapes météo
(les 2 dernières commandes) et l'étape 5 pour prendre en compte les nouveaux relevés.

```powershell
docker compose --profile ml up -d mlflow
docker compose --profile jobs run --rm spark-job spark/ml/train.py
```

Résultats dans MLflow : http://localhost:5000

## Arrêter et reprendre

```powershell
docker compose --profile core --profile cdc --profile ml stop      # arrêter, sans rien effacer
docker compose --profile core --profile cdc up -d                  # reprendre
```

Ne **pas** utiliser `docker compose down -v` : l'option `-v` efface toutes les données.

## Problèmes fréquents

| Message | Solution |
|---|---|
| `failed to connect to the docker API` | Docker Desktop n'est pas lancé |
| `port is already allocated` | Un autre projet Docker utilise ce port : l'arrêter |
| `no space left on device` | Libérer de l'espace disque, puis redémarrer Docker Desktop |
| `PATH_NOT_FOUND` | Une étape précédente n'a pas été lancée : reprendre dans l'ordre |
