"""Contrôle qualité Great Expectations sur la couche Silver (et la règle « vélos <= capacité »).

Les règles bloquantes sont déjà appliquées PENDANT l'écriture de Silver (spark/quality/rules.py :
lignes invalides mises en quarantaine). Great Expectations vérifie APRÈS coup, sur la table publiée,
que les données respectent le contrat attendu, et produit un rapport HTML (Data Docs).

  docker compose --profile quality run --rm quality        -> rapport dans data/qualite/
Code de sortie 1 si une attente n'est pas respectée (tâche Airflow en échec).
"""
import os
import sys
from datetime import datetime, timedelta, timezone

import great_expectations as gx
import pyarrow.dataset as pads
from deltalake import DeltaTable

BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
STORAGE = {"AWS_ENDPOINT_URL": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
           "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"], "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
           "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true"}
OUT = os.getenv("GE_DIR", "/app/out")
E = gx.expectations


def read(path, filt=None, columns=None):
    ds = DeltaTable(f"s3://{BUCKET}/{path}", storage_options=STORAGE).to_pyarrow_dataset()
    return ds.to_table(filter=filt, columns=columns).to_pandas()


def station_status():
    """Relevés Silver des 2 derniers jours + capacité de la version actuelle de chaque station (Gold)."""
    today = datetime.now(timezone.utc).date()
    df = read("silver/station_status", pads.field("event_date").isin([today - timedelta(days=1), today]),
              ["station_id", "last_reported_ts", "num_bikes_available", "num_ebikes_available",
               "num_bikes_disabled", "num_docks_available", "num_docks_disabled", "is_installed", "is_renting"])
    dim = read("gold/dim_station", columns=["station_id", "capacity", "is_current"])
    dim = dim[dim["is_current"] & dim["station_id"].notna()][["station_id", "capacity"]]
    df = df.merge(dim, on="station_id", how="left")
    df["bikes_total"] = df["num_bikes_available"] + df["num_bikes_disabled"]
    return df


SUITES = {
    "silver_station_status": (station_status, [
        E.ExpectTableRowCountToBeBetween(min_value=1000),
        E.ExpectColumnValuesToNotBeNull(column="station_id"),
        E.ExpectColumnValuesToNotBeNull(column="last_reported_ts"),
        E.ExpectCompoundColumnsToBeUnique(column_list=["station_id", "last_reported_ts"]),
        E.ExpectColumnValuesToBeBetween(column="num_bikes_available", min_value=0, max_value=200),
        E.ExpectColumnValuesToBeBetween(column="num_docks_available", min_value=0, max_value=200),
        E.ExpectColumnValuesToBeInSet(column="is_installed", value_set=[True, False]),
        E.ExpectColumnPairValuesAToBeGreaterThanB(column_A="num_bikes_available", column_B="num_ebikes_available",
                                                  or_equal=True),
        # règle métier du cahier des charges : vélos <= capacité de la station (référentiel PostgreSQL).
        # mostly = 0,99 : Citi Bike dépasse parfois la capacité (« valet » : vélos garés autour des bornes).
        E.ExpectColumnPairValuesAToBeGreaterThanB(column_A="capacity", column_B="num_bikes_available",
                                                  or_equal=True, mostly=0.99, ignore_row_if="either_value_is_missing"),
        E.ExpectColumnValuesToNotBeNull(column="capacity", mostly=0.98),   # station connue du référentiel
    ]),
    "silver_weather": (lambda: read("silver/weather", columns=["observation_ts", "temperature_c",
                                                               "precipitation_mm", "humidity_pct", "hour"]), [
        E.ExpectColumnValuesToBeUnique(column="observation_ts"),
        E.ExpectColumnValuesToBeBetween(column="temperature_c", min_value=-30, max_value=45),
        E.ExpectColumnValuesToBeBetween(column="precipitation_mm", min_value=0, max_value=100),
        E.ExpectColumnValuesToBeBetween(column="humidity_pct", min_value=0, max_value=100),
        E.ExpectColumnValuesToBeBetween(column="hour", min_value=0, max_value=23),
    ]),
}


def main():
    ctx = gx.get_context(mode="file", project_root_dir=OUT)
    source = ctx.data_sources.add_or_update_pandas("lakehouse")
    ok = True
    for name, (load, expectations) in SUITES.items():
        df = load()
        asset = source.add_dataframe_asset(name) if name not in [a.name for a in source.assets] else source.get_asset(name)
        batch_def = asset.add_batch_definition_whole_dataframe(f"{name}_batch") \
            if f"{name}_batch" not in [b.name for b in asset.batch_definitions] else asset.get_batch_definition(f"{name}_batch")
        suite = ctx.suites.add_or_update(gx.ExpectationSuite(name=name, expectations=expectations))
        vd = ctx.validation_definitions.add_or_update(gx.ValidationDefinition(name=f"{name}_validation",
                                                                              data=batch_def, suite=suite))
        cp = ctx.checkpoints.add_or_update(gx.Checkpoint(name=f"{name}_checkpoint", validation_definitions=[vd],
                                                         actions=[gx.checkpoint.UpdateDataDocsAction(name="docs")]))
        result = cp.run(batch_parameters={"dataframe": df})
        print(f"\n[great_expectations] {name} : {len(df):,} lignes -> {'OK ✅' if result.success else 'ÉCHEC ⚠'}", flush=True)
        for vr in result.run_results.values():
            for r in vr.results:
                cfg = r.expectation_config
                col = cfg.kwargs.get("column") or cfg.kwargs.get("column_list") or \
                      (f"{cfg.kwargs.get('column_A')} >= {cfg.kwargs.get('column_B')}" if "column_A" in cfg.kwargs else "")
                pct = r.result.get("unexpected_percent")
                print(f"  {'✓' if r.success else '✗'} {cfg.type:<48} {str(col):<40} "
                      f"{'' if pct is None else f'{pct:.3f} % hors règle'}", flush=True)
        ok &= result.success
    print(f"\n[great_expectations] rapport HTML : {OUT}/gx/uncommitted/data_docs/local_site/index.html", flush=True)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
