# SmartBike : conformité RGPD

Les abonnés de SmartBike sont **fictifs** (5 000 profils générés par `ingestion/seed_referential.py`).
Ils sont traités comme s'ils étaient réels : c'est ce traitement que ce document décrit.

## 1. Registre du traitement (article 30, version simplifiée)

| Élément | Contenu |
|---|---|
| Traitement | Analyse de l'usage du service de vélos par profil d'abonnés |
| Finalité | Comprendre qui utilise le service (âge, zone, formule) pour adapter l'offre et le rééquilibrage |
| Base légale | Intérêt légitime de l'opérateur (statistiques internes), sur données pseudonymisées puis agrégées |
| Personnes concernées | Abonnés du service |
| Données | Voir l'inventaire ci-dessous. Aucune donnée sensible (article 9) |
| Destinataires | Équipe data (Silver, accès restreint) ; tableaux de bord : seulement des agrégats k-anonymes (Gold) |
| Durées de conservation | PostgreSQL : durée de l'abonnement. Kafka : **7 jours**. Lakehouse : tant que l'abonné existe, effacé sur demande |
| Sécurité | Secrets dans `.env` (non versionné), pseudonymisation par clé secrète, accès MinIO par identifiants, réseau Docker isolé |

La prédiction des stations vides ou pleines n'utilise **aucune** donnée d'abonné.

## 2. Inventaire des données et traitement appliqué

| Colonne (PostgreSQL) | Catégorie | Kafka (7 j) | Bronze / Silver | Gold publié |
|---|---|---|---|---|
| `subscriber_id` | identifiant | en clair | `subscriber_key` = SHA-256(secret, id) | absent |
| `first_name`, `last_name` | identifiant direct | en clair | **supprimé** | absent |
| `email`, `phone` | identifiant direct | en clair | **supprimé** | absent |
| `birth_year` | quasi-identifiant | en clair | `age_band` (tranche d'âge) | tranche |
| `home_lat`, `home_lon` | quasi-identifiant | en clair | `home_zone` (carreau de ~5 km) | carreau ou « autre » |
| `signup_date` | quasi-identifiant | en clair | `signup_month` | absent |
| `plan`, `consent_marketing` | utile | en clair | conservés | comptages |

## 3. Mesures techniques

1. **Protection dès la conception (article 25) : pseudonymisation à l'entrée de Bronze.**
   `spark/rgpd/pseudo.py`, appelé par `spark/bronze/kafka_to_bronze.py`. Les noms, e-mails et téléphones
   ne sont jamais écrits dans le lakehouse. C'est la seule exception au principe « Bronze = brut ».
2. **Minimisation (article 5).** On garde une tranche d'âge au lieu de l'année de naissance, un carreau
   de 5 km au lieu de l'adresse, un mois au lieu d'une date. Silver ne garde que l'état actuel de chaque
   abonné, sans historique (`spark/silver/subscribers_silver.py`).
3. **Clé secrète.** Le pseudonyme est un hachage avec un secret (`RGPD_SECRET`). Sans ce secret, on ne
   peut pas retrouver un abonné en hachant tous les identifiants possibles. Ces données restent malgré
   tout des **données personnelles** (pseudonymes), d'où la procédure d'effacement.
4. **k-anonymat (k = 5) sur ce qui est publié.** `spark/gold/subscribers_profile.py` ne publie que des
   comptages par (tranche d'âge, zone, formule). Un groupe de moins de 5 abonnés voit sa zone remplacée
   par « autre », ou il est supprimé. Résultat actuel : 277 groupes, le plus petit compte 5 abonnés ;
   16 abonnés sur 5 000 ne sont pas publiés.
5. **Limitation de la conservation dans Kafka.** Le topic `pg.referentiel.subscribers` est limité à
   7 jours (`retention.ms`), au lieu de la rétention illimitée des autres topics (rejeu Kappa). Les
   abonnés peuvent être reconstruits à partir de PostgreSQL, qui reste la source.
6. **Secrets.** Les mots de passe et la clé RGPD sont dans `.env` (ignoré par git). Dans Airflow, ils sont
   transmis en `private_environment` et ne s'affichent jamais dans l'interface ni dans les journaux.

## 4. Droit à l'effacement (article 17)

DAG Airflow `smartbike_rgpd_effacement`, déclenché avec l'identifiant de l'abonné :

```
pseudonyme → supprimer_postgres → bronze_cdc → [silver_abonnes, silver_historique_stations] → effacer_lakehouse → cloturer_demande
```

| Étape | Effet |
|---|---|
| `supprimer_postgres` | DELETE dans la base de référence ; demande inscrite dans `referentiel.erasure_requests` avec le **pseudonyme** seulement |
| `bronze_cdc` + `silver_abonnes` | Debezium publie la suppression ; Silver supprime la ligne |
| `silver_historique_stations` | Met à jour l'autre lecteur de `bronze/referentiel_cdc` avant le VACUUM (voir l'incident ci-dessous) |
| `effacer_lakehouse` | DELETE dans Bronze et Silver, puis `VACUUM RETAIN 0 HOURS` : les anciens fichiers sont détruits, le « voyage dans le temps » Delta ne peut plus retrouver la donnée |
| `cloturer_demande` | date de fin dans le registre |

**Preuve automatique.** L'outil vérifie qu'il ne reste aucune ligne de l'abonné **et** qu'aucun fichier de
données hors de la version actuelle n'existe sur le disque (`leftover_files`).

**Résultat du test du 22/12/2026** (abonné fictif) : 6 tâches réussies en environ 4 minutes. Il restait 0 ligne
dans PostgreSQL, Bronze et Silver, et 0 ancien fichier. La demande a été clôturée dans le registre.

**Kafka.** Les messages de l'abonné restent au plus **8 jours** dans le topic : 7 jours de rétention, plus le temps
de clôture du segment. Ce délai reste inférieur au délai légal d'un mois.

### Incident corrigé (26/12)

Le `VACUUM RETAIN 0 HOURS` détruit les anciens fichiers de Bronze. Un flux Spark qui n'a pas encore lu ces fichiers échoue ensuite (« No such file »). C'est arrivé à l'historique des stations, qui ne tourne qu'une fois par heure : le fichier détruit le 22/12 ne contenait que l'événement de suppression de l'abonné, donc aucune donnée de station n'a été perdue. Le flux a été relancé une fois avec `spark.sql.files.ignoreMissingFiles=true`. Depuis, le DAG met à jour **tous** les lecteurs de `bronze/referentiel_cdc` avant d'effacer.

## 5. Vérifications

```bash
docker compose --profile jobs run --rm spark-job spark/rgpd/lakehouse.py audit     # 0 identifiant direct, k-anonymat
docker compose --profile jobs run --rm spark-tests spark/tests/test_rgpd.py         # 6 tests
```

Tests automatiques :
- les identifiants disparaissent ;
- les pseudonymes calculés par Spark et par Python sont identiques ;
- une suppression Debezium est bien appliquée ;
- les autres topics ne sont pas modifiés ;
- après l'effacement, il ne reste aucun ancien fichier et l'ancienne version n'est plus lisible ;
- le k-anonymat est respecté dans Gold.

## 6. Limites connues

- **Clé unique.** Si `RGPD_SECRET` fuit, les pseudonymes peuvent être recalculés à partir des identifiants. En production, il faudrait
  un coffre à secrets (Vault…) et une rotation de la clé.
- **Conf Airflow.** L'identifiant fourni au DAG d'effacement est conservé dans la base d'Airflow. En production,
  il faudrait la purger régulièrement (`airflow db clean`).
- **Sauvegardes.** Les volumes Docker ne sont pas sauvegardés. Une sauvegarde devrait suivre la même règle d'effacement.
- **Données fictives.** Il n'y a pas d'analyse d'impact (AIPD) : elle serait à mener avec des données réelles.
