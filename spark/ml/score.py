"""Scoring des stations : prédictions à t+30 min, top 20 à rééquilibrer, suivi de la dérive.

  une fois : docker compose --profile jobs run --rm spark-job spark/ml/score.py
  (en continu, c'est spark/pipeline_live.py qui l'appelle à chaque cycle)

À chaque appel :
  1. charge les modèles « champion » du registre MLflow ; s'ils ont changé depuis l'appel précédent,
     ils sont RECHARGÉS sans arrêter le flux (promotion d'un challenger = effet immédiat) ;
  2. calcule les features du dernier quart d'heure de chaque station (MÊME fonction qu'à
     l'entraînement : aucune différence entre entraînement et production) ;
  3. écrit les prédictions dans gold/predictions (historique) et le classement dans
     gold/rebalancing_top20 ;
  4. compare les prédictions d'il y a 30 min à la réalité -> gold/model_health (dérive).
"""
# =====================================================================================
# EN SIMPLE : ce fichier UTILISE les modèles (il n'entraîne rien). Toutes les 2 minutes :
#   - il demande à MLflow « qui est le champion ? » et charge ce modèle ;
#   - il prédit l'état de chaque station dans 30 min (vélos, risque vide, risque pleine) ;
#   - il classe les 20 stations à traiter en priorité par les camions ;
#   - il vérifie les prédictions d'il y a 30 min : MAE, F1, et alerte de dérive (Grafana).
# =====================================================================================
import os

import mlflow
from delta.tables import DeltaTable
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.common.spark_session import get_spark, table_path
from spark.ml.features import HORIZON_MIN, build_features, station_profile
from spark.ml.train import MODEL_NAMES

# les 3 tables Gold écrites par ce fichier (affichées par le tableau de bord et Grafana)
PREDICTIONS = table_path("gold", "predictions")
TOP20 = table_path("gold", "rebalancing_top20")
HEALTH = table_path("gold", "model_health")
TARGET_FILL = 0.5           # objectif du camion : ramener la station à moitié pleine
DRIFT_RATIO = 1.10          # dérive si l'erreur du modèle dépasse de 10 % celle de la persistance

_cache = {}                 # modèles chargés : {nom: (version, modèle, seuil)}
_profile = {}               # profil historique des stations (trajets de septembre : ne change pas)


def champions():
    """Charge (ou garde en mémoire) les champions ; recharge si la version a changé."""
    # charger un modèle prend du temps : on le garde en mémoire (_cache) et on ne le
    # recharge que si MLflow annonce une nouvelle version championne
    client = MlflowClient()
    for kind, name in MODEL_NAMES.items():                 # bikes, empty, full
        v = client.get_model_version_by_alias(name, "champion")
        if kind not in _cache or _cache[kind][0] != v.version:
            if kind in _cache:
                print(f"[score] nouveau champion {name} v{v.version} (avant v{_cache[kind][0]}) : rechargé", flush=True)
            # v.source = emplacement du modèle dans MinIO ; le seuil d'alerte est dans les tags
            _cache[kind] = (v.version, PipelineModel.load(v.source), float(v.tags.get("threshold", 0) or 0))
    return _cache


def latest_features(spark) -> DataFrame:
    # indices du DERNIER quart d'heure de chaque station (ce qu'on veut prédire maintenant)
    g = lambda n: spark.read.format("delta").load(table_path("gold", n))
    status = g("fact_station_status_15min")
    last = status.agg(F.max("bucket_ts")).first()[0]      # le quart d'heure le plus récent
    # on ne lit que la dernière heure et quart (assez pour les tendances sur 15 / 30 / 60 min)
    recent = status.filter(F.col("bucket_ts") >= F.lit(last) - F.expr("INTERVAL 75 MINUTES"))   # 1 h d'historique
    dates = g("dim_date")
    if "df" not in _profile:      # calculé une fois par processus, puis gardé en mémoire
        _profile["df"] = station_profile(g("fact_trips_hourly"), dates).persist()
    # MÊME fonction qu'à l'entraînement (features.py)
    feats = build_features(recent, g("dim_station"), dates, g("dim_weather_hour"), _profile["df"])
    # dernier quart d'heure de chaque station, s'il est récent (station muette depuis 30 min = ignorée)
    w = Window.partitionBy("station_id").orderBy(F.desc("bucket_ts"))
    return (feats.filter(F.col("bucket_ts") >= F.lit(last) - F.expr("INTERVAL 30 MINUTES"))
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))


def predict(feats: DataFrame, models) -> DataFrame:
    # applique les 3 champions aux indices, puis rassemble leurs réponses sur une seule ligne
    ve, m_empty, t_empty = models["empty"]                 # version, modèle, seuil (0,56)
    vf, m_full, t_full = models["full"]                    # version, modèle, seuil (0,36)
    vb, m_bikes, _ = models["bikes"]
    keep = ["station_id", "bucket_ts"]
    pe = m_empty.transform(feats).select(*keep, vector_to_array("probability")[1].alias("p_empty"))  # risque vide
    pf = m_full.transform(feats).select(*keep, vector_to_array("probability")[1].alias("p_full"))    # risque pleine
    pb = m_bikes.transform(feats).select(*keep, F.col("prediction").alias("_delta"))   # changement de vélos
    return (feats.join(pe, keep).join(pf, keep).join(pb, keep)
            # vélos prédits = vélos actuels + changement, entre 0 et la capacité, arrondi à 0,1
            .withColumn("bikes_pred", F.round(F.least(F.greatest(F.col("bikes_last") + F.col("_delta"), F.lit(0.0)),
                                                      F.greatest("places", "bikes_last")), 1))
            # alerte si la probabilité dépasse le seuil choisi à l'entraînement
            .withColumn("alert_empty", F.col("p_empty") >= t_empty)
            .withColumn("alert_full", F.col("p_full") >= t_full)
            .withColumn("target_ts", F.col("bucket_ts") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES"))  # heure visée
            .withColumn("model_versions", F.lit(f"empty=v{ve} full=v{vf} bikes=v{vb}"))   # traçabilité
            .withColumn("scored_ts", F.current_timestamp())    # heure du calcul (sert à mesurer la latence)
            .select("station_id", "station_sk", "bucket_ts", "target_ts", "bucket_local", "bikes_last", "docks_last",
                    "places", "bikes_pred", F.round("p_empty", 3).alias("p_empty"), F.round("p_full", 3).alias("p_full"),
                    "alert_empty", "alert_full", "prof_departures", "prof_arrivals", "model_versions", "scored_ts"))


def rebalancing_top20(pred: DataFrame, dim_station: DataFrame, n=20) -> DataFrame:
    """Classe les stations : risque de rupture x nombre d'usagers concernés dans l'heure.

    Une station qui va se vider dans un quartier où 10 vélos partent par heure passe avant une
    station calme au même risque : elle perdra plus de courses.
    """
    # priorité « vide »   = risque vide   x (1 + départs habituels)
    # priorité « pleine » = risque pleine x (1 + arrivées habituelles)
    p = (pred.withColumn("prio_empty", F.col("p_empty") * (1 + F.col("prof_departures")))
             .withColumn("prio_full", F.col("p_full") * (1 + F.col("prof_arrivals")))
             # l'action dépend du risque le plus fort
             .withColumn("action", F.when(F.col("prio_empty") >= F.col("prio_full"), "apporter des vélos")
                                    .otherwise("retirer des vélos"))
             .withColumn("priority", F.round(F.greatest("prio_empty", "prio_full"), 3))
             .withColumn("risk", F.greatest("p_empty", "p_full"))
             # vélos à déplacer pour revenir à moitié pleine (ex. 30 places, 2 prévus -> 13 à apporter)
             .withColumn("bikes_to_move", F.abs(F.round(F.col("places") * TARGET_FILL - F.col("bikes_pred"))).cast("int")))
    names = dim_station.select("station_sk", "name", "short_name", "region", "lat", "lon")   # nom et position
    w = Window.orderBy(F.desc("priority"), "station_id")      # tri : la plus prioritaire en premier
    # on ne garde que les stations à risque (au moins 50 %), puis les 20 premières
    return (p.filter("risk >= 0.5").join(F.broadcast(names), "station_sk", "left")
            .withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n)
            .select("rank", "short_name", "name", "region", "lat", "lon", "action", "bikes_to_move", "bikes_last",
                    "places", "bikes_pred", "p_empty", "p_full", "priority", "bucket_local", "target_ts"))


def model_health(predictions: DataFrame, status: DataFrame) -> DataFrame:
    """Prédictions dont l'échéance est passée, comparées à la réalité (par quart d'heure)."""
    # EN SIMPLE : l'évaluation EN PRODUCTION. Une prédiction faite à 10 h 00 pour 10 h 30
    # est comparée au vrai relevé de 10 h 30 dès qu'il arrive.
    real = status.filter("renting_all_bucket").select(
        "station_id", F.col("bucket_ts").alias("target_ts"), F.col("bikes_last").alias("bikes_real"),
        F.col("is_empty").alias("empty_real"), F.col("is_full").alias("full_real"))
    j = predictions.join(real, ["station_id", "target_ts"])   # prédiction + réalité sur la même ligne
    err = lambda c: F.avg(F.abs(F.col(c) - F.col("bikes_real")))   # MAE = moyenne des écarts sans signe
    n = lambda c: F.sum(F.when(c, 1).otherwise(0))                 # compter les lignes où c est vrai
    h = j.groupBy("target_ts").agg(                                # un résultat par quart d'heure
        F.count("*").alias("n_stations"),
        # MAE du modèle, et MAE de la persistance (« bikes_last » = rien ne change)
        F.round(err("bikes_pred"), 3).alias("mae_model"), F.round(err("bikes_last"), 3).alias("mae_persistence"),
        # pour le F1 : bonnes alertes (tp), vraies ruptures (real), alertes données (pred)
        n(F.col("alert_empty") & F.col("empty_real")).alias("tp_empty"), n(F.col("empty_real")).alias("real_empty"),
        n(F.col("alert_empty")).alias("pred_empty"),
        n(F.col("alert_full") & F.col("full_real")).alias("tp_full"), n(F.col("full_real")).alias("real_full"),
        n(F.col("alert_full")).alias("pred_full"))
    # F1 = 2 x tp / (vraies ruptures + alertes) : même résultat que 2PR / (P + R)
    f1 = lambda tp, a, b: F.when(F.col(a) + F.col(b) > 0, F.round(2 * F.col(tp) / (F.col(a) + F.col(b)), 3))
    return (h.withColumn("f1_empty", f1("tp_empty", "real_empty", "pred_empty"))
             .withColumn("f1_full", f1("tp_full", "real_full", "pred_full"))
             # dérive : le modèle se trompe plus de 10 % de plus que la persistance -> tuile rouge Grafana
             .withColumn("drift", F.col("mae_model") > F.col("mae_persistence") * DRIFT_RATIO))


def run(spark) -> None:
    # un cycle complet (appelé toutes les 2 minutes par pipeline_live.py)
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    models = champions()                                   # 1. charger les champions
    feats = latest_features(spark).persist()               # 2. indices du dernier quart d'heure
    pred = predict(feats, models).persist()                # 3. prédire
    n = pred.count()
    # 4. ajouter les prédictions à l'historique (MERGE : pas de doublon si on relance)
    if not DeltaTable.isDeltaTable(spark, PREDICTIONS):
        pred.limit(0).write.format("delta").save(PREDICTIONS)    # 1re fois : créer la table vide
    (DeltaTable.forPath(spark, PREDICTIONS).alias("t")
        .merge(pred.alias("s"), "t.station_id = s.station_id AND t.bucket_ts = s.bucket_ts")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    # 5. recalculer le top 20 (remplace l'ancien)
    dim = spark.read.format("delta").load(table_path("gold", "dim_station"))
    top = rebalancing_top20(pred, dim)
    top.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(TOP20)

    # 6. vérifier les anciennes prédictions contre la réalité (santé du modèle)
    status = spark.read.format("delta").load(table_path("gold", "fact_station_status_15min"))
    health = model_health(spark.read.format("delta").load(PREDICTIONS), status)
    health.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(HEALTH)
    # 7. résumé affiché dans les journaux
    last = health.orderBy(F.desc("target_ts")).first()
    alerts = pred.agg(F.sum(F.col("alert_empty").cast("int")), F.sum(F.col("alert_full").cast("int"))).first()
    print(f"[score] {n} stations prédites pour {pred.agg(F.max('target_ts')).first()[0]} UTC | "
          f"alertes : {alerts[0]} vides, {alerts[1]} pleines | top 20 écrit", flush=True)
    if last:
        print(f"[score] dernière vérification ({last.target_ts} UTC, {last.n_stations} stations) : "
              f"MAE modèle={last.mae_model} persistance={last.mae_persistence} | "
              f"F1 vide={last.f1_empty} pleine={last.f1_full} | dérive={'OUI' if last.drift else 'non'}", flush=True)
    feats.unpersist(); pred.unpersist()                    # libérer la mémoire


if __name__ == "__main__":
    # lancement manuel : un seul cycle, puis affichage du top 20
    s = get_spark("ml_score")
    run(s)
    s.read.format("delta").load(TOP20).orderBy("rank").show(20, truncate=28)
