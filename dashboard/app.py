"""Tableau de bord SmartBike : lit les tables Gold (Delta Lake sur MinIO) et les sert à la page web.

  docker compose --profile viz up -d dashboard   ->  http://localhost:8050

Lecture directe des tables Delta avec delta-rs (sans Spark : réponse en quelques millisecondes).
Les lectures sont mises en cache 30 s : la chaîne temps réel écrit toutes les 2 minutes.
"""
import json
import math
import os
import time
import urllib.request
from datetime import timedelta

import pandas as pd
from deltalake import DeltaTable
from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
STORAGE = {
    "AWS_ENDPOINT_URL": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
    "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
    "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
}
TZ = "America/New_York"
HERE = os.path.dirname(__file__)

app = FastAPI(title="SmartBike")
app.mount("/static", StaticFiles(directory=os.path.join(HERE, "static")), name="static")
_cache: dict = {}


def table(name: str, filt=None, columns=None, layer="gold") -> pd.DataFrame:
    """Lit <layer>/<name> (filtre pyarrow optionnel). Table absente -> DataFrame vide."""
    try:
        ds = DeltaTable(f"s3://{BUCKET}/{layer}/{name}", storage_options=STORAGE).to_pyarrow_dataset()
    except Exception:
        return pd.DataFrame()
    df = ds.to_table(filter=filt, columns=columns).to_pandas()
    for c in df.columns:              # Delta renvoie des heures UTC « avec fuseau » : on les garde en UTC sans fuseau
        if isinstance(df[c].dtype, pd.DatetimeTZDtype):
            df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None)
    return df


def cached(key: str, fn, ttl=30):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (time.time(), val)
    return val


def clean(records):
    """NaN -> None (JSON valide) et horodatages -> texte ISO."""
    out = []
    for r in records:
        out.append({k: (None if isinstance(v, float) and math.isnan(v) else
                        v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()})
    return out


def to_local(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s).dt.tz_localize("UTC").dt.tz_convert(TZ).dt.tz_localize(None)


# --------------------------------------------------------------------------- temps réel
def live():
    dim = table("dim_station", columns=["station_sk", "station_id", "short_name", "name", "region",
                                        "lat", "lon", "is_current"])
    pred = table("predictions")
    if pred.empty:
        return {"ready": False}
    last = pred["bucket_ts"].max()
    p = pred[pred["bucket_ts"] >= last - timedelta(minutes=30)].sort_values("bucket_ts")
    p = p.groupby("station_id").tail(1)                  # dernière prédiction de chaque station
    st = p.merge(dim.drop(columns=["station_id"]), on="station_sk", how="left")
    st["state_now"] = (st["bikes_last"] == 0).map({True: "vide"}).fillna(
        (st["docks_last"] == 0).map({True: "pleine"})).fillna("normal")
    st["risk"] = st[["p_empty", "p_full"]].max(axis=1)
    st["state_pred"] = "normal"
    st.loc[st["alert_full"], "state_pred"] = "pleine"
    st.loc[st["alert_empty"], "state_pred"] = "vide"
    stations = st[["short_name", "name", "region", "lat", "lon", "bikes_last", "docks_last", "places",
                   "bikes_pred", "p_empty", "p_full", "risk", "state_now", "state_pred"]].dropna(subset=["lat"])

    top = table("rebalancing_top20")
    health = table("model_health")
    health = health.sort_values("target_ts") if len(health) else health
    checked = health[health["n_stations"] >= 100] if len(health) else health
    last_h = checked.iloc[-1].to_dict() if len(checked) else None

    by_region = (st.assign(vide=st["state_pred"] == "vide", pleine=st["state_pred"] == "pleine")
                 .groupby(st["region"].fillna("Inconnue"))[["vide", "pleine"]].sum()
                 .assign(stations=st.groupby(st["region"].fillna("Inconnue")).size())
                 .reset_index().rename(columns={"region": "zone"}).sort_values("stations", ascending=False))
    return {
        "ready": True,
        "updated_utc": last.isoformat(),
        "updated_local": to_local(pd.Series([last])).iloc[0].isoformat(),
        "target_local": to_local(pd.Series([last + timedelta(minutes=30)])).iloc[0].isoformat(),
        "model_versions": str(p["model_versions"].iloc[-1]),
        "kpi": {
            "stations": int(len(st)),
            "empty_now": int((st["state_now"] == "vide").sum()),
            "full_now": int((st["state_now"] == "pleine").sum()),
            "empty_pred": int(st["alert_empty"].sum()),
            "full_pred": int(st["alert_full"].sum()),
            "mae_model": last_h and last_h["mae_model"],
            "mae_persistence": last_h and last_h["mae_persistence"],
            "drift": bool(last_h["drift"]) if last_h else None,
            "health_checked": int(last_h["n_stations"]) if last_h else 0,
        },
        "stations": clean(stations.to_dict("records")),
        "top20": clean(top.sort_values("rank").to_dict("records")) if len(top) else [],
        "regions": clean(by_region.to_dict("records")),
    }


def timeline():
    """% de stations vides / pleines par quart d'heure (24 dernières heures collectées)."""
    f = table("fact_station_status_15min", columns=["bucket_ts", "is_empty", "is_full", "renting_all_bucket"])
    if f.empty:
        return []
    f = f[f["renting_all_bucket"] & (f["bucket_ts"] >= f["bucket_ts"].max() - timedelta(hours=24))]
    g = f.groupby("bucket_ts").agg(n=("is_empty", "size"), vide=("is_empty", "mean"), pleine=("is_full", "mean"))
    g = g[g["n"] >= 1000].reset_index()                   # quarts d'heure complets uniquement
    g["t"] = to_local(g["bucket_ts"])
    g["vide"] = (g["vide"] * 100).round(1)
    g["pleine"] = (g["pleine"] * 100).round(1)
    return clean(g[["t", "vide", "pleine", "n"]].to_dict("records"))


def health_series():
    h = table("model_health")
    if h.empty:
        return []
    h = h[h["n_stations"] >= 100].sort_values("target_ts").tail(96)
    h["t"] = to_local(h["target_ts"])
    return clean(h[["t", "n_stations", "mae_model", "mae_persistence", "f1_empty", "f1_full", "drift"]]
                 .to_dict("records"))


# --------------------------------------------------------------------------- analyse historique
def analytics():
    trips = table("fact_trips_hourly", columns=["date_key", "hour", "departures", "weather_key"])
    dates = table("dim_date", columns=["date_key", "day_type"])
    weather = table("dim_weather_hour", columns=["weather_key", "rain_class"])
    if trips.empty:
        return {}
    t = trips.merge(dates, on="date_key")
    days = t.groupby("day_type")["date_key"].nunique()
    prof = (t.groupby(["day_type", "hour"])["departures"].sum().reset_index())
    prof["moy"] = (prof["departures"] / prof["day_type"].map(days)).round(0)
    hourly = {k: [int(x) for x in g.sort_values("hour")["moy"]] for k, g in prof.groupby("day_type")
              if k in ("semaine", "weekend")}

    cube = table("cube_trajets")
    rain = []
    if len(cube):
        c = cube[(cube["region"] == "(tous)") & (cube["day_type"] == "(tous)") & (cube["rain_class"] != "(tous)")]
        order = {"sec": 0, "pluie_faible": 1, "pluie_forte": 2}
        c = c[c["rain_class"].isin(order)].sort_values("rain_class", key=lambda s: s.map(order))
        rain = [{"classe": r.rain_class, "departs": float(r.departs_moyens_par_station_heure),
                 "heures": int(r.nb_station_heures)} for r in c.itertuples()]
    dispo = table("cube_disponibilite")
    periods = []
    if len(dispo):
        d = dispo[(dispo["region"] == "(tous)") & (dispo["day_type"] == "(tous)") & (dispo["period"] != "(tous)")]
        order = {"nuit": 0, "pointe_matin": 1, "journee": 2, "pointe_soir": 3, "soiree": 4}
        d = d[d["nb_quarts_heure"] >= 1000].sort_values("period", key=lambda s: s.map(order))
        periods = clean(d[["period", "pct_vide", "pct_pleine", "nb_quarts_heure"]].to_dict("records"))
    return {"hourly": hourly, "rain": rain, "periods": periods,
            "trips_total": int(trips["departures"].sum()), "days": int(t["date_key"].nunique())}


MLFLOW = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODELS = [  # (nom dans le registre, libellé, métrique, baselines à afficher)
    ("smartbike_demande_departs", "Départs de l'heure suivante", "rmse", ["baseline_persistance", "baseline_semaine"]),
    ("smartbike_demande_arrivees", "Arrivées de l'heure suivante", "rmse", ["baseline_persistance", "baseline_semaine"]),
    ("smartbike_bikes", "Vélos disponibles à 30 min", "rmse", ["baseline"]),
    ("smartbike_empty", "Station vide à 30 min", "f1", ["baseline"]),
    ("smartbike_full", "Station pleine à 30 min", "f1", ["baseline"]),
]


def mlflow_get(path):
    with urllib.request.urlopen(f"{MLFLOW}/api/2.0/mlflow/{path}", timeout=5) as r:
        return json.load(r)


def models():
    out = []
    for name, label, metric, bases in MODELS:
        try:
            v = mlflow_get(f"registered-models/alias?name={name}&alias=champion")["model_version"]
            run = mlflow_get(f"runs/get?run_id={v['run_id']}")["run"]
        except Exception:
            continue
        m = {x["key"]: x["value"] for x in run["data"].get("metrics", [])}
        p = {x["key"]: x["value"] for x in run["data"].get("params", [])}
        out.append({"label": label, "metric": metric, "version": v["version"], "algo": p.get("algo"),
                    "n_test": p.get("n_test"), "model": m.get(f"test_{metric}"),
                    "baselines": {b: m.get(f"{b}_{metric}") for b in bases}})
    return out


# --------------------------------------------------------------------------- routes
@app.get("/")
def index():
    # pas de cache pour la page : le navigateur voit tout de suite une nouvelle version
    return FileResponse(os.path.join(HERE, "static", "index.html"), headers={"Cache-Control": "no-cache"})


@app.get("/api/live")
def api_live():
    return JSONResponse(cached("live", live))


@app.get("/api/timeline")
def api_timeline():
    return JSONResponse({"timeline": cached("timeline", timeline), "health": cached("health", health_series)})


@app.get("/metrics")
def prometheus_metrics():
    """Indicateurs de surveillance au format Prometheus (lus par Grafana)."""
    from metrics import render
    return cached("metrics", render, ttl=20)


@app.get("/api/models")
def api_models():
    return JSONResponse(cached("models", models, ttl=300))


@app.get("/api/analytics")
def api_analytics():
    return JSONResponse(cached("analytics", analytics, ttl=3600))


# ------------------------------------------------------------------ explorateur du lakehouse
LAYERS = {
    "bronze": ("Bronze", "données brutes, telles qu'elles arrivent de Kafka"),
    "silver": ("Silver", "données nettoyées, dédupliquées et contrôlées"),
    "gold": ("Gold", "tables prêtes pour l'analyse et les prédictions"),
}


def list_tables(layer: str) -> list[str]:
    """Noms des tables Delta d'une couche (dossiers qui contiennent un _delta_log)."""
    import pyarrow.fs as pafs
    fs = pafs.S3FileSystem(endpoint_override=STORAGE["AWS_ENDPOINT_URL"], scheme="http",
                           access_key=STORAGE["AWS_ACCESS_KEY_ID"], secret_key=STORAGE["AWS_SECRET_ACCESS_KEY"],
                           region=STORAGE["AWS_REGION"])
    infos = fs.get_file_info(pafs.FileSelector(f"{BUCKET}/{layer}", allow_not_found=True))
    names = []
    for i in infos:
        if i.type == pafs.FileType.Directory:
            log = fs.get_file_info(f"{i.path}/_delta_log")
            if log.type == pafs.FileType.Directory:
                names.append(i.base_name)
    return sorted(names)


def table_summary(layer: str, name: str) -> dict:
    """Taille, lignes et dernière opération, lues dans le journal Delta (sans lire les données)."""
    dt = DeltaTable(f"s3://{BUCKET}/{layer}/{name}", storage_options=STORAGE)
    adds = dt.get_add_actions(flatten=True).to_pandas()
    last = dt.history(1)[0]
    rows = adds["num_records"].sum() if "num_records" in adds else None
    return {
        "layer": layer, "name": name, "version": dt.version(),
        "rows": None if rows is None or pd.isna(rows) else int(rows),
        "files": int(len(adds)), "size_mb": round(float(adds["size_bytes"].sum()) / 1e6, 1),
        "partitions": dt.metadata().partition_columns,
        "updated_utc": pd.to_datetime(last.get("timestamp"), unit="ms").isoformat() if last.get("timestamp") else None,
        "operation": last.get("operation"),
    }


def lakehouse():
    out = []
    for layer, (label, desc) in LAYERS.items():
        tables = []
        for name in list_tables(layer):
            try:
                tables.append(table_summary(layer, name))
            except Exception as e:          # une table illisible ne doit pas casser la page
                tables.append({"layer": layer, "name": name, "error": str(e)[:120]})
        out.append({"layer": layer, "label": label, "description": desc, "tables": tables})
    return out


def table_detail(layer: str, name: str) -> dict:
    dt = DeltaTable(f"s3://{BUCKET}/{layer}/{name}", storage_options=STORAGE)
    sample = dt.to_pyarrow_dataset().head(8).to_pandas()
    for c in sample.columns:
        if sample[c].dtype == object:   # textes longs (JSON bruts de Bronze) : on coupe pour l'affichage
            sample[c] = sample[c].map(lambda v: v if not isinstance(v, str) or len(v) <= 90 else v[:90] + "…")
        elif isinstance(sample[c].dtype, pd.DatetimeTZDtype):
            sample[c] = sample[c].dt.tz_convert("UTC").dt.tz_localize(None)
    history = [{"version": h.get("version"), "operation": h.get("operation"),
                "timestamp_utc": pd.to_datetime(h.get("timestamp"), unit="ms").isoformat() if h.get("timestamp") else None}
               for h in dt.history(6)]
    schema = [{"name": f.name, "type": str(f.type)} for f in dt.schema().fields]
    return {"layer": layer, "name": name, "schema": schema, "sample": clean(sample.to_dict("records")), "history": history}


@app.get("/api/lakehouse")
def api_lakehouse():
    return JSONResponse(cached("lakehouse", lakehouse, ttl=120))


@app.get("/api/lakehouse/{layer}/{name}")
def api_lakehouse_table(layer: str, name: str):
    if layer not in LAYERS or not name.replace("_", "").isalnum():
        return JSONResponse({"error": "table inconnue"}, status_code=404)
    return JSONResponse(cached(f"lh:{layer}:{name}", lambda: table_detail(layer, name), ttl=60))
