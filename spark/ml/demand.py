"""Modèle de DEMANDE : départs et arrivées de chaque station l'heure suivante (trajets de septembre).

  docker compose --profile ml up -d mlflow
  docker compose --profile jobs run --rm spark-job spark/ml/demand.py

Pourquoi ce 2e modèle ? Le modèle « vide / pleine à 30 min » a besoin de relevés GBFS collectés en
continu, et nous en avons peu. Les trajets couvrent un mois entier (5 millions de lignes) : on peut
y entraîner et évaluer sérieusement un modèle qui sert la même décision. Une station où les
départs vont dépasser les arrivées va se vider : c'est là qu'il faut amener des vélos.

Une ligne = une station à la fin de l'heure h ; on prédit les départs et les arrivées de l'heure h+1.
Grille COMPLÈTE stations x heures : une heure sans trajet compte 0 (sinon le modèle ne verrait jamais
les heures calmes). Features connues à la fin de l'heure h uniquement :
  - départs / arrivées des heures h, h-1, h-2, de la même heure la veille et la semaine précédente ;
  - moyenne des 7 derniers jours à la même heure ; moyenne des 24 dernières heures ;
  - calendrier de l'heure visée, météo observée de l'heure h.
Découpage temporel : les 7 premiers jours servent seulement d'historique aux features ;
développement jusqu'au ~23 septembre, test sur la dernière semaine.
Baselines : persistance (« comme l'heure qui vient de passer ») et même heure la semaine dernière.
"""
import os
from datetime import timedelta

import mlflow
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spark.common.spark_session import LAKE, get_spark, table_path
from spark.ml.train import current_champion, fit, temporal_folds, temporal_split

PURGE = timedelta(hours=1)
WEATHER = ["temperature_c", "precipitation_mm", "wind_kmh"]
LAGS = {"h": 0, "h1": 1, "h2": 2, "veille": 23, "sem": 167}   # décalage vers le passé, en heures
FEATURES = ([f"{k}_{lag}" for k in ("dep", "arr") for lag in LAGS]
            + ["dep_moy_7j", "arr_moy_7j", "dep_moy_24h", "arr_moy_24h",
               "hour_sin", "hour_cos", "day_of_week", "is_weekend_i", "is_holiday_i", *WEATHER])
TARGETS = {"departs": ("y_dep", "dep_h", "dep_sem"), "arrivees": ("y_arr", "arr_h", "arr_sem")}


def build_dataset(trips_hourly, dim_station, dim_date, weather):
    stations = (dim_station.filter("is_current AND station_id IS NOT NULL").select("short_name")
                .join(trips_hourly.select("short_name").distinct(), "short_name"))
    bounds = trips_hourly.agg(F.min("hour_ts").alias("a"), F.max("hour_ts").alias("b")).first()
    hours = trips_hourly.sparkSession.sql(
        f"SELECT explode(sequence(TIMESTAMP'{bounds.a}', TIMESTAMP'{bounds.b}', INTERVAL 1 HOUR)) AS hour_ts")
    grid = (stations.crossJoin(hours)
            .join(trips_hourly.select("short_name", "hour_ts", F.col("departures").alias("dep"),
                                      F.col("arrivals").alias("arr")), ["short_name", "hour_ts"], "left")
            .fillna(0, ["dep", "arr"]))
    w = Window.partitionBy("short_name").orderBy("hour_ts")     # grille complète : 1 ligne = 1 heure
    for k in ("dep", "arr"):
        for name, lag in LAGS.items():
            grid = grid.withColumn(f"{k}_{name}", F.lag(k, lag).over(w) if lag else F.col(k))
        grid = (grid.withColumn(f"{k}_moy_7j", sum(F.lag(k, 24 * d - 1).over(w) for d in range(1, 8)) / 7)
                    .withColumn(f"{k}_moy_24h", F.avg(k).over(w.rowsBetween(-23, 0))))
    target = F.col("hour_ts") + F.expr("INTERVAL 1 HOUR")
    grid = (grid.withColumn("y_dep", F.lead("dep", 1).over(w)).withColumn("y_arr", F.lead("arr", 1).over(w))
            .withColumn("hour_sin", F.sin(2 * F.pi() * F.hour(target) / 24))
            .withColumn("hour_cos", F.cos(2 * F.pi() * F.hour(target) / 24))
            .withColumn("date_key", F.date_format(target, "yyyyMMdd").cast("int"))
            .withColumn("weather_key", F.date_format("hour_ts", "yyyyMMddHH").cast("long")))
    cal = dim_date.select("date_key", "day_of_week", F.col("is_weekend").cast("int").alias("is_weekend_i"),
                          F.col("is_holiday").cast("int").alias("is_holiday_i"))
    met = weather.select("weather_key", *WEATHER)
    out = (grid.join(F.broadcast(cal), "date_key").join(F.broadcast(met), "weather_key", "left")
           .filter(F.col("dep_sem").isNotNull() & F.col("y_dep").isNotNull()))
    return out.select("short_name", F.col("hour_ts").alias("bucket_ts"), "y_dep", "y_arr",
                      *[F.col(c).cast("double").alias(c) for c in FEATURES])


def metrics(df, label, pred):
    e = F.col(pred) - F.col(label)
    r = df.agg(F.sqrt(F.avg(e * e)).alias("rmse"), F.avg(F.abs(e)).alias("mae")).first()
    return {"rmse": r.rmse, "mae": r.mae}


def candidates(label):
    c = dict(labelCol=label, featuresCol="features")
    return {"lineaire": LinearRegression(regParam=0.1, **c),
            "random_forest": RandomForestRegressor(numTrees=40, maxDepth=8, subsamplingRate=0.5, seed=42, **c),
            "gbt": GBTRegressor(maxIter=30, maxDepth=5, stepSize=0.1, subsamplingRate=0.5, seed=42, **c)}


def predict(model, df):
    return model.transform(df).withColumn("pred", F.greatest(F.col("prediction"), F.lit(0.0)))


def train_target(name, data, dev, first_test, client):
    label, persist_col, week_col = TARGETS[name]
    reg_name = f"smartbike_demande_{name}"
    develop = data.filter(F.col("bucket_ts") <= dev[-1]).persist()
    test = data.filter(F.col("bucket_ts") >= first_test).persist()
    with mlflow.start_run(run_name=f"demande_{name}") as run:
        cv = {}
        for algo, est in candidates(label).items():
            scores = []
            for tr_end, va_start, va_end in temporal_folds(dev, purge=PURGE):
                m = fit(est, develop.filter(F.col("bucket_ts") <= tr_end), FEATURES, WEATHER)
                va = develop.filter(F.col("bucket_ts").between(va_start, va_end))
                scores.append(metrics(predict(m, va), label, "pred")["rmse"])
            cv[algo] = sum(scores) / len(scores)
            mlflow.log_metric(f"cv_rmse_{algo}", cv[algo])
            print(f"[demande] {name} : validation croisée {algo} rmse={cv[algo]:.3f}", flush=True)
        best = min(cv, key=cv.get)
        model = fit(candidates(label)[best], develop, FEATURES, WEATHER)

        res = metrics(predict(model, test), label, "pred")
        base = metrics(test, label, persist_col)
        week = metrics(test, label, week_col)
        champ = current_champion(client, reg_name)
        champ_res = metrics(predict(PipelineModel.load(champ.source), test), label, "pred") if champ else None
        promote = res["rmse"] < base["rmse"] and (champ is None or res["rmse"] < champ_res["rmse"])

        path = f"{LAKE}/models/{reg_name}/{run.info.run_id}"
        model.write().overwrite().save(path)
        n_dev, n_test = develop.count(), test.count()
        mlflow.log_params({"algo": best, "n_dev": n_dev, "n_test": n_test, "dev_fin": dev[-1],
                           "test_debut": first_test, "horizon": "1 heure"})
        mlflow.log_metrics({**{f"test_{k}": v for k, v in res.items()},
                            **{f"baseline_persistance_{k}": v for k, v in base.items()},
                            **{f"baseline_semaine_{k}": v for k, v in week.items()},
                            **({f"champion_{k}": v for k, v in champ_res.items()} if champ else {})})
        last = model.stages[-1]
        if hasattr(last, "featureImportances"):
            imp = dict(sorted(zip(FEATURES, map(float, last.featureImportances.toArray())), key=lambda x: -x[1]))
            mlflow.log_dict(imp, "feature_importances.json")
            print(f"[demande] {name} : features les plus utiles : {list(imp)[:6]}")
        if not client.search_registered_models(f"name='{reg_name}'"):
            client.create_registered_model(reg_name)
        v = client.create_model_version(reg_name, source=path, run_id=run.info.run_id,
                                        tags={"algo": best, "test_rmse": str(res["rmse"])})
        client.set_registered_model_alias(reg_name, "champion" if promote else "challenger", v.version)

    fmt = lambda d: f"rmse={d['rmse']:.3f} mae={d['mae']:.3f}"
    print(f"[demande] {name} : dev={n_dev} test={n_test} | modèle retenu={best}")
    print(f"[demande] {name} :   test modèle                 {fmt(res)}")
    print(f"[demande] {name} :   test persistance            {fmt(base)}")
    print(f"[demande] {name} :   test même heure sem. passée {fmt(week)}")
    if champ:
        print(f"[demande] {name} :   test champion v{champ.version}            {fmt(champ_res)}")
    print(f"[demande] {name} : version {v.version} -> {'CHAMPION' if promote else 'challenger (non promu)'}", flush=True)
    develop.unpersist(); test.unpersist()


def main():
    spark = get_spark("ml_demand")
    mlflow.set_tracking_uri(os.environ["MLFLOW_TRACKING_URI"])
    mlflow.set_experiment("smartbike")
    g = lambda n: spark.read.format("delta").load(table_path("gold", n))
    data = build_dataset(g("fact_trips_hourly"), g("dim_station"), g("dim_date"), g("dim_weather_hour")).persist()
    times = sorted(r[0] for r in data.select("bucket_ts").distinct().collect())
    dev, first_test = temporal_split(times, test_share=0.25, purge=PURGE)
    print(f"[demande] {data.count()} lignes station x heure, du {times[0]} au {times[-1]} ; "
          f"test à partir du {first_test}", flush=True)
    for name in TARGETS:
        train_target(name, data, dev, first_test, MlflowClient())


if __name__ == "__main__":
    main()
