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

PREDICTIONS = table_path("gold", "predictions")
TOP20 = table_path("gold", "rebalancing_top20")
HEALTH = table_path("gold", "model_health")
TARGET_FILL = 0.5           # objectif du camion : ramener la station à moitié pleine
DRIFT_RATIO = 1.10          # dérive si l'erreur du modèle dépasse de 10 % celle de la persistance

_cache = {}                 # modèles chargés : {nom: (version, modèle, seuil)}
_profile = {}               # profil historique des stations (trajets de septembre : ne change pas)


def champions():
    """Charge (ou garde en mémoire) les champions ; recharge si la version a changé."""
    client = MlflowClient()
    for kind, name in MODEL_NAMES.items():
        v = client.get_model_version_by_alias(name, "champion")
        if kind not in _cache or _cache[kind][0] != v.version:
            if kind in _cache:
                print(f"[score] nouveau champion {name} v{v.version} (avant v{_cache[kind][0]}) : rechargé", flush=True)
            _cache[kind] = (v.version, PipelineModel.load(v.source), float(v.tags.get("threshold", 0) or 0))
    return _cache


def latest_features(spark) -> DataFrame:
    g = lambda n: spark.read.format("delta").load(table_path("gold", n))
    status = g("fact_station_status_15min")
    last = status.agg(F.max("bucket_ts")).first()[0]
    recent = status.filter(F.col("bucket_ts") >= F.lit(last) - F.expr("INTERVAL 75 MINUTES"))   # 1 h d'historique
    dates = g("dim_date")
    if "df" not in _profile:      # calculé une fois par processus, puis gardé en mémoire
        _profile["df"] = station_profile(g("fact_trips_hourly"), dates).persist()
    feats = build_features(recent, g("dim_station"), dates, g("dim_weather_hour"), _profile["df"])
    # dernier quart d'heure de chaque station, s'il est récent (station muette depuis 30 min = ignorée)
    w = Window.partitionBy("station_id").orderBy(F.desc("bucket_ts"))
    return (feats.filter(F.col("bucket_ts") >= F.lit(last) - F.expr("INTERVAL 30 MINUTES"))
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))


def predict(feats: DataFrame, models) -> DataFrame:
    ve, m_empty, t_empty = models["empty"]
    vf, m_full, t_full = models["full"]
    vb, m_bikes, _ = models["bikes"]
    keep = ["station_id", "bucket_ts"]
    pe = m_empty.transform(feats).select(*keep, vector_to_array("probability")[1].alias("p_empty"))
    pf = m_full.transform(feats).select(*keep, vector_to_array("probability")[1].alias("p_full"))
    pb = m_bikes.transform(feats).select(*keep, F.col("prediction").alias("_delta"))
    return (feats.join(pe, keep).join(pf, keep).join(pb, keep)
            .withColumn("bikes_pred", F.round(F.least(F.greatest(F.col("bikes_last") + F.col("_delta"), F.lit(0.0)),
                                                      F.greatest("places", "bikes_last")), 1))
            .withColumn("alert_empty", F.col("p_empty") >= t_empty)
            .withColumn("alert_full", F.col("p_full") >= t_full)
            .withColumn("target_ts", F.col("bucket_ts") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES"))
            .withColumn("model_versions", F.lit(f"empty=v{ve} full=v{vf} bikes=v{vb}"))
            .withColumn("scored_ts", F.current_timestamp())
            .select("station_id", "station_sk", "bucket_ts", "target_ts", "bucket_local", "bikes_last", "docks_last",
                    "places", "bikes_pred", F.round("p_empty", 3).alias("p_empty"), F.round("p_full", 3).alias("p_full"),
                    "alert_empty", "alert_full", "prof_departures", "prof_arrivals", "model_versions", "scored_ts"))


def rebalancing_top20(pred: DataFrame, dim_station: DataFrame, n=20) -> DataFrame:
    """Classe les stations : risque de rupture x nombre d'usagers concernés dans l'heure.

    Une station qui va se vider dans un quartier où 10 vélos partent par heure passe avant une
    station calme au même risque : elle perdra plus de courses.
    """
    p = (pred.withColumn("prio_empty", F.col("p_empty") * (1 + F.col("prof_departures")))
             .withColumn("prio_full", F.col("p_full") * (1 + F.col("prof_arrivals")))
             .withColumn("action", F.when(F.col("prio_empty") >= F.col("prio_full"), "apporter des vélos")
                                    .otherwise("retirer des vélos"))
             .withColumn("priority", F.round(F.greatest("prio_empty", "prio_full"), 3))
             .withColumn("risk", F.greatest("p_empty", "p_full"))
             .withColumn("bikes_to_move", F.abs(F.round(F.col("places") * TARGET_FILL - F.col("bikes_pred"))).cast("int")))
    names = dim_station.select("station_sk", "name", "short_name", "region", "lat", "lon")
    w = Window.orderBy(F.desc("priority"), "station_id")
    return (p.filter("risk >= 0.5").join(F.broadcast(names), "station_sk", "left")
            .withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= n)
            .select("rank", "short_name", "name", "region", "lat", "lon", "action", "bikes_to_move", "bikes_last",
                    "places", "bikes_pred", "p_empty", "p_full", "priority", "bucket_local", "target_ts"))


def model_health(predictions: DataFrame, status: DataFrame) -> DataFrame:
    """Prédictions dont l'échéance est passée, comparées à la réalité (par quart d'heure)."""
    real = status.filter("renting_all_bucket").select(
        "station_id", F.col("bucket_ts").alias("target_ts"), F.col("bikes_last").alias("bikes_real"),
        F.col("is_empty").alias("empty_real"), F.col("is_full").alias("full_real"))
    j = predictions.join(real, ["station_id", "target_ts"])
    err = lambda c: F.avg(F.abs(F.col(c) - F.col("bikes_real")))
    n = lambda c: F.sum(F.when(c, 1).otherwise(0))
    h = j.groupBy("target_ts").agg(
        F.count("*").alias("n_stations"),
        F.round(err("bikes_pred"), 3).alias("mae_model"), F.round(err("bikes_last"), 3).alias("mae_persistence"),
        n(F.col("alert_empty") & F.col("empty_real")).alias("tp_empty"), n(F.col("empty_real")).alias("real_empty"),
        n(F.col("alert_empty")).alias("pred_empty"),
        n(F.col("alert_full") & F.col("full_real")).alias("tp_full"), n(F.col("full_real")).alias("real_full"),
        n(F.col("alert_full")).alias("pred_full"))
    f1 = lambda tp, a, b: F.when(F.col(a) + F.col(b) > 0, F.round(2 * F.col(tp) / (F.col(a) + F.col(b)), 3))
    return (h.withColumn("f1_empty", f1("tp_empty", "real_empty", "pred_empty"))
             .withColumn("f1_full", f1("tp_full", "real_full", "pred_full"))
             .withColumn("drift", F.col("mae_model") > F.col("mae_persistence") * DRIFT_RATIO))


def run(spark) -> None:
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    models = champions()
    feats = latest_features(spark).persist()
    pred = predict(feats, models).persist()
    n = pred.count()
    if not DeltaTable.isDeltaTable(spark, PREDICTIONS):
        pred.limit(0).write.format("delta").save(PREDICTIONS)
    (DeltaTable.forPath(spark, PREDICTIONS).alias("t")
        .merge(pred.alias("s"), "t.station_id = s.station_id AND t.bucket_ts = s.bucket_ts")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    dim = spark.read.format("delta").load(table_path("gold", "dim_station"))
    top = rebalancing_top20(pred, dim)
    top.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(TOP20)

    status = spark.read.format("delta").load(table_path("gold", "fact_station_status_15min"))
    health = model_health(spark.read.format("delta").load(PREDICTIONS), status)
    health.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(HEALTH)
    last = health.orderBy(F.desc("target_ts")).first()
    alerts = pred.agg(F.sum(F.col("alert_empty").cast("int")), F.sum(F.col("alert_full").cast("int"))).first()
    print(f"[score] {n} stations prédites pour {pred.agg(F.max('target_ts')).first()[0]} UTC | "
          f"alertes : {alerts[0]} vides, {alerts[1]} pleines | top 20 écrit", flush=True)
    if last:
        print(f"[score] dernière vérification ({last.target_ts} UTC, {last.n_stations} stations) : "
              f"MAE modèle={last.mae_model} persistance={last.mae_persistence} | "
              f"F1 vide={last.f1_empty} pleine={last.f1_full} | dérive={'OUI' if last.drift else 'non'}", flush=True)
    feats.unpersist(); pred.unpersist()


if __name__ == "__main__":
    s = get_spark("ml_score")
    run(s)
    s.read.format("delta").load(TOP20).orderBy("rank").show(20, truncate=28)
