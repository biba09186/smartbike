"""Entraînement MLlib, comparaison à la baseline de persistance, suivi et registre MLflow.

  docker compose --profile ml up -d mlflow
  docker compose --profile jobs run --rm spark-job spark/ml/train.py

Trois modèles : nombre de vélos à t+30 (régression), station vide à t+30, station pleine à t+30.

Découpage TEMPOREL (jamais aléatoire) :  [---- développement 80 % ----] purge [-- test 20 % --]
  - le choix du modèle se fait par validation croisée temporelle DANS la partie développement
    (on valide toujours sur des instants postérieurs à ceux de l'entraînement) ;
  - le seuil de décision est choisi sur ces mêmes validations ;
  - le test ne sert qu'UNE fois, pour le score final ;
  - purge de 30 min entre deux blocs : sinon l'étiquette d'une ligne d'entraînement
    (état à t+30) tomberait dans la période de test.

Baseline de persistance : « dans 30 min, la station sera comme maintenant ».
Promotion : le nouveau modèle devient « champion » s'il bat la persistance ET le champion actuel
sur la même période de test.
"""
import json
import os
from datetime import timedelta

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

from spark.common.spark_session import LAKE, get_spark, table_path
from spark.ml.features import FEATURES, HORIZON_MIN, add_labels, build_features, station_profile

N_FOLDS = 3
PURGE = timedelta(minutes=HORIZON_MIN)
WEATHER = ["temperature_c", "precipitation_mm", "wind_kmh"]
MODEL_NAMES = {"bikes": "smartbike_bikes", "empty": "smartbike_empty", "full": "smartbike_full"}


def load_inputs(spark):
    g = lambda n: spark.read.format("delta").load(table_path("gold", n))
    status, dates = g("fact_station_status_15min"), g("dim_date")
    feats = build_features(status, g("dim_station"), dates, g("dim_weather_hour"),
                           station_profile(g("fact_trips_hourly"), dates))
    return status, feats


# ------------------------------------------------------------------ découpage temporel
def temporal_split(times: list, test_share=0.2, purge=PURGE):
    """(dernier instant de développement, premier instant de test), avec purge."""
    first_test = times[int(len(times) * (1 - test_share))]
    dev = [t for t in times if t < first_test - purge]
    return dev, first_test


def temporal_folds(dev: list, k=N_FOLDS, purge=PURGE):
    """Validation croisée à fenêtre croissante : [(fin_train, début_val, fin_val)]."""
    size = len(dev) // (k + 1)
    folds = []
    for i in range(1, k + 1):
        start = dev[i * size]
        end = dev[-1] if i == k else dev[(i + 1) * size - 1]
        folds.append((start - purge, start, end))
    return folds


# ------------------------------------------------------------------ modèles
def candidates(kind: str) -> dict:
    if kind == "bikes":
        c = dict(labelCol="y_delta", featuresCol="features")
        return {"lineaire": LinearRegression(regParam=0.1, **c),
                "random_forest": RandomForestRegressor(numTrees=60, maxDepth=8, seed=42, **c),
                "gbt": GBTRegressor(maxIter=40, maxDepth=5, stepSize=0.1, seed=42, **c)}
    c = dict(labelCol="y", featuresCol="features", weightCol="w")
    return {"logistique": LogisticRegression(regParam=0.01, **c),
            "random_forest": RandomForestClassifier(numTrees=60, maxDepth=8, seed=42, **c),
            "gbt": GBTClassifier(maxIter=40, maxDepth=5, stepSize=0.1, seed=42, **c)}


def fit(estimator, train, features=FEATURES, weather=WEATHER):
    if "y" in train.columns:            # classes déséquilibrées : la classe rare pèse plus lourd
        p = train.agg(F.avg("y")).first()[0] or 0.0
        ratio = min(10.0, ((1 - p) / p) ** 0.5) if p > 0 else 1.0
        train = train.withColumn("w", F.when(F.col("y") == 1, ratio).otherwise(1.0))
    cols = [c + "_imp" if c in weather else c for c in features]
    return Pipeline(stages=[
        Imputer(inputCols=weather, outputCols=[c + "_imp" for c in weather]),
        VectorAssembler(inputCols=cols, outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features"), estimator]).fit(train)


def predict_bikes(model, df):
    """Le modèle prédit la VARIATION ; on borne le résultat entre 0 et le nombre de places."""
    return (model.transform(df)
            .withColumn("pred", F.least(F.greatest(F.col("bikes_last") + F.col("prediction"), F.lit(0.0)),
                                        F.greatest("places", "bikes_last"))))


def predict_proba(model, df):
    return model.transform(df).withColumn("p", vector_to_array("probability")[1])


# ------------------------------------------------------------------ métriques
def reg_metrics(df, pred: str) -> dict:
    e = F.col(pred) - F.col("bikes_30")
    r = df.agg(F.sqrt(F.avg(e * e)).alias("rmse"), F.avg(F.abs(e)).alias("mae")).first()
    return {"rmse": r.rmse, "mae": r.mae}


def prf(tp, fp, fn) -> dict:
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return {"precision": precision, "recall": recall,
            "f1": 2 * precision * recall / (precision + recall) if precision + recall else 0.0}


def clf_metrics(df, positive) -> dict:
    y, p = F.col("y") == 1, positive
    n = lambda c: F.sum(F.when(c, 1).otherwise(0))
    r = df.agg(n(y & p).alias("tp"), n(~y & p).alias("fp"), n(y & ~p).alias("fn")).first()
    return prf(r.tp or 0, r.fp or 0, r.fn or 0)


def best_threshold(oof) -> float:
    """Seuil maximisant le F1 sur les prédictions de validation."""
    h = oof.groupBy(F.floor(F.col("p") * 50).alias("b")).agg(
        F.sum("y").alias("pos"), F.count("*").alias("n")).collect()
    total = sum(r.pos for r in h)

    def f1(t):
        sel = [r for r in h if r.b >= t]
        tp = sum(r.pos for r in sel)
        return prf(tp, sum(r.n for r in sel) - tp, total - tp)["f1"]
    return max(range(1, 50), key=f1) / 50


def auc_pr(df) -> float:
    return BinaryClassificationEvaluator(labelCol="y", rawPredictionCol="rawPrediction",
                                         metricName="areaUnderPR").evaluate(df)


# ------------------------------------------------------------------ registre MLflow
def current_champion(client, name):
    try:
        return client.get_model_version_by_alias(name, "champion")
    except Exception:
        return None


def evaluate(kind, model, threshold, test) -> dict:
    if kind == "bikes":
        return reg_metrics(predict_bikes(model, test), "pred")
    scored = predict_proba(model, test).persist()
    out = {**clf_metrics(scored, F.col("p") >= threshold), "auc_pr": auc_pr(scored)}
    scored.unpersist()
    return out


def train_one(kind, data, dev, first_test, client):
    name = MODEL_NAMES[kind]
    if kind != "bikes":
        data = data.withColumn("y", F.col(f"y_{kind}"))
    develop = data.filter(F.col("bucket_ts") <= dev[-1]).persist()
    test = data.filter(F.col("bucket_ts") >= first_test).persist()
    better = min if kind == "bikes" else max

    with mlflow.start_run(run_name=kind) as run:
        # 1. choix du modèle par validation croisée temporelle
        cv, oof = {}, {}
        for algo, est in candidates(kind).items():
            scores, parts = [], []
            for tr_end, va_start, va_end in temporal_folds(dev):
                tr = develop.filter(F.col("bucket_ts") <= tr_end)
                va = develop.filter(F.col("bucket_ts").between(va_start, va_end))
                m = fit(est, tr)
                if kind == "bikes":
                    scores.append(reg_metrics(predict_bikes(m, va), "pred")["rmse"])
                else:
                    pv = predict_proba(m, va)
                    scores.append(auc_pr(pv))
                    parts.append(pv.select("p", "y"))
            cv[algo] = sum(scores) / len(scores)
            oof[algo] = parts
            mlflow.log_metric(f"cv_{algo}", cv[algo])
        best = better(cv, key=cv.get)

        # 2. seuil de décision, puis réentraînement sur tout le développement
        threshold = 0.0
        if kind != "bikes":
            u = oof[best][0]
            for p in oof[best][1:]:
                u = u.unionByName(p)
            threshold = best_threshold(u)
        model = fit(candidates(kind)[best], develop)

        # 3. score final sur le test + baseline
        metrics = evaluate(kind, model, threshold, test)
        if kind == "bikes":
            base = reg_metrics(test, "bikes_last")
        else:
            base = clf_metrics(test, F.col(f"is_{kind}_i") == 1)
        key = "rmse" if kind == "bikes" else "f1"
        wins = (lambda a, b: a < b) if kind == "bikes" else (lambda a, b: a > b)
        beats_baseline = wins(metrics[key], base[key])

        # 4. champion / challenger sur la même période de test
        champ = current_champion(client, name)
        champ_metrics = None
        if champ:
            champ_metrics = evaluate(kind, PipelineModel.load(champ.source),
                                     float(champ.tags["threshold"]), test)
        promote = beats_baseline and (champ is None or wins(metrics[key], champ_metrics[key]))

        path = f"{LAKE}/models/{name}/{run.info.run_id}"
        model.write().overwrite().save(path)
        n_dev, n_test = develop.count(), test.count()
        mlflow.log_params({"algo": best, "threshold": threshold, "horizon_min": HORIZON_MIN,
                           "n_dev": n_dev, "n_test": n_test, "dev_debut": dev[0], "dev_fin": dev[-1],
                           "test_debut": first_test, "n_folds": N_FOLDS})
        mlflow.log_metrics({**{f"test_{k}": v for k, v in metrics.items()},
                            **{f"baseline_{k}": v for k, v in base.items()},
                            **({f"champion_{k}": v for k, v in champ_metrics.items()} if champ else {})})
        mlflow.log_dict({"features": FEATURES}, "features.json")
        last = model.stages[-1]
        if hasattr(last, "featureImportances"):
            imp = dict(sorted(zip(FEATURES, map(float, last.featureImportances.toArray())),
                              key=lambda x: -x[1]))
            mlflow.log_dict(imp, "feature_importances.json")
            print(f"[train] {kind} : features les plus utiles : {list(imp)[:6]}")

        if not client.search_registered_models(f"name='{name}'"):
            client.create_registered_model(name)
        v = client.create_model_version(name, source=path, run_id=run.info.run_id,
                                        tags={"threshold": str(threshold), "algo": best,
                                              "test_" + key: str(metrics[key])})
        client.set_registered_model_alias(name, "champion" if promote else "challenger", v.version)

    fmt = lambda d: " ".join(f"{k}={v:.3f}" for k, v in d.items())
    print(f"[train] {kind} : dev={n_dev} test={n_test} | validation croisée : {fmt(cv)}")
    print(f"[train] {kind} : modèle retenu={best} seuil={threshold:.2f}")
    print(f"[train] {kind} :   test modèle      {fmt(metrics)}")
    print(f"[train] {kind} :   test persistance {fmt(base)}")
    if champ:
        print(f"[train] {kind} :   test champion v{champ.version} {fmt(champ_metrics)}")
    print(f"[train] {kind} : version {v.version} -> {'CHAMPION' if promote else 'challenger (non promu)'}", flush=True)
    develop.unpersist(); test.unpersist()


def main():
    spark = get_spark("ml_train")
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment("smartbike")
    status, feats = load_inputs(spark)
    data = add_labels(feats, status).persist()
    times = sorted(r[0] for r in data.select("bucket_ts").distinct().collect())
    dev, first_test = temporal_split(times)
    print(f"[train] {data.count()} exemples, {len(times)} quarts d'heure du {times[0]} au {times[-1]} (UTC) ; "
          f"test à partir du {first_test}", flush=True)
    for kind in MODEL_NAMES:
        train_one(kind, data, dev, first_test, MlflowClient())


if __name__ == "__main__":
    main()
