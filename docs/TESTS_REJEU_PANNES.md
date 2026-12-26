# Rejeu Kafka mesuré et tests de panne (26/12/2026)

Machine : PC portable, 12 cœurs, 16 Go de RAM, Docker Desktop (WSL2). Toute la plateforme tournait pendant les tests.

## 1. Rejeu Kappa : reconstruire depuis Kafka

Outil : `spark/tools/replay_test.py`. Il relit un topic **depuis l'offset 0** dans une table neuve,
chronomètre, puis compare avec la table Bronze message par message, sur la clé (partition, offset).

```bash
docker compose --profile jobs run --rm spark-job spark/tools/replay_test.py --topic trips --bronze trips
```

| Topic | Messages relus | Durée | Débit | Perdus | Doublons | Contenu différent |
|---|---|---|---|---|---|---|
| `weather` | 4 329 | 22 s | 193 msg/s* | 0 | 0 | 0 |
| `station_status` | 1 797 119 | 35 s | 50 709 msg/s | 0 | 0 | 0 |
| `trips` | 4 982 855 | 70 s | 70 892 msg/s | 0 | 0 | 0 |

\* Le petit topic météo est dominé par le temps de démarrage de Spark, environ 20 s.

**Conclusion :** 6,8 millions de messages relus en un peu plus de 2 minutes. Bronze est **identique** au journal Kafka.
La rétention illimitée de Kafka permet bien de tout reconstruire : c'est le principe de l'architecture Kappa.
Seul le topic des abonnés est limité à 7 jours, pour le RGPD (voir `docs/RGPD.md`).

## 2. Tests de panne

| # | Panne provoquée | Comportement observé | Reprise | Données |
|---|---|---|---|---|
| 1 | `docker kill` du job Spark Bronze (arrêt brutal, SIGKILL) | Le retard grimpe jusqu'à 5 042 messages, soit 2 relevés. Docker ne relance pas un conteneur tué à la main : c'est la règle de `restart: unless-stopped`. Un vrai plantage, lui, est relancé automatiquement | Après relance, retard revenu à **0 en 85 s** | 0 perte, 0 doublon |
| 2 | `docker kill` de la chaîne temps réel **au milieu d'un cycle** | Le cycle interrompu n'est pas validé. Au redémarrage, chaque job repart de son **checkpoint** | 1er cycle complet **2 min 20 s** après la relance (démarrage de Spark compris), latence revenue à 75 s | Prédictions écrites par MERGE : pas de doublon |
| 3 | **Kafka arrêté 75 s** pendant que le producteur GBFS publie | Le producteur garde les messages dans sa file (librdkafka, producteur idempotent, `acks=all`) et réessaie | Kafka opérationnel 14 s après sa relance ; les relevés en attente sont livrés aussitôt | `err=0` côté producteur ; 0 perte, 0 doublon dans Bronze |

**Contrôle final après les 3 pannes :** un nouveau rejeu complet de `station_status` (1 842 497 messages) a donné
**0 perte, 0 doublon, 0 différence**. Le retard de Bronze était revenu à 0 et la latence de bout en bout à 60 s.

### Ce qui garantit ces résultats
- **Producteur idempotent** (`enable.idempotence`, `acks=all`) : un message réessayé n'est pas écrit deux fois dans Kafka.
- **Checkpoints Spark Structured Streaming** : chaque job sait exactement jusqu'où il a lu.
- **Écritures Delta transactionnelles** :
  - Bronze : append avec `txnAppId`/`txnVersion`, ce qui rend l'écriture idempotente ;
  - Silver et Gold : MERGE / replaceWhere.

  Un micro-batch interrompu est soit entièrement écrit, soit pas du tout.
- **Politique de redémarrage** `unless-stopped` sur tous les services longs.

### À montrer en soutenance (Grafana, http://localhost:3000)
Arrête `gbfs-producer` dans Docker Desktop : la tuile « Relevés / min » passe au rouge en moins d'une minute.
Relance-le : elle redevient verte, et le retard de Bronze redescend à 0.
