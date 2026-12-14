"""Cubes OLAP en Spark SQL sur le modèle en étoile Gold (GROUP BY CUBE).

  docker compose --profile jobs run --rm spark-job spark/gold/cube.py

GROUP BY CUBE(a, b, c) calcule en UNE requête les agrégats pour toutes les combinaisons
de dimensions : (a,b,c), (a,b), (a,c), (b,c), (a), (b), (c) et le total général.
Une dimension « repliée » est affichée « (tous) » (fonction grouping()).

  - gold/cube_disponibilite : % de quarts d'heure où les stations sont vides / pleines
                              par région x type de jour x période de la journée
  - gold/cube_trajets       : départs moyens par station et par heure
                              par région x type de jour x pluie
"""
from spark.common.spark_session import get_spark, table_path

TABLES = ["dim_station", "dim_date", "dim_time", "dim_weather_hour",
          "fact_station_status_15min", "fact_trips_hourly"]


def label(col: str) -> str:
    return f"CASE WHEN grouping({col}) = 1 THEN '(tous)' ELSE {col} END AS {col.split('.')[-1]}"


CUBE_DISPO = f"""
SELECT {label('s.region')}, {label('d.day_type')}, {label('t.period')},
       COUNT(*)                                        AS nb_quarts_heure,
       ROUND(100 * AVG(CAST(f.is_empty AS INT)), 1)    AS pct_vide,
       ROUND(100 * AVG(CAST(f.is_full  AS INT)), 1)    AS pct_pleine,
       ROUND(AVG(f.fill_rate), 3)                      AS taux_remplissage_moyen
FROM fact_station_status_15min f
JOIN dim_station s ON f.station_sk = s.station_sk
JOIN dim_date    d ON f.date_key   = d.date_key
JOIN dim_time    t ON f.time_key   = t.time_key
WHERE f.renting_all_bucket          -- une station hors service n'est pas une station « vide »
GROUP BY CUBE(s.region, d.day_type, t.period)
"""

CUBE_TRAJETS = f"""
SELECT {label('s.region')}, {label('d.day_type')}, {label('w.rain_class')},
       COUNT(*)                          AS nb_station_heures,
       SUM(f.departures)                 AS departs,
       ROUND(AVG(f.departures), 2)       AS departs_moyens_par_station_heure,
       ROUND(AVG(f.net_flow), 3)         AS flux_net_moyen
FROM fact_trips_hourly f
JOIN dim_station      s ON f.station_sk  = s.station_sk
JOIN dim_date         d ON f.date_key    = d.date_key
JOIN dim_weather_hour w ON f.weather_key = w.weather_key
WHERE f.hour BETWEEN 7 AND 20
GROUP BY CUBE(s.region, d.day_type, w.rain_class)
"""


def main():
    spark = get_spark("gold_cube")
    for t in TABLES:
        spark.read.format("delta").load(table_path("gold", t)).createOrReplaceTempView(t)

    for name, sql, show_where in [
        ("cube_disponibilite", CUBE_DISPO, "region = '(tous)'"),
        ("cube_trajets", CUBE_TRAJETS, "region IN ('(tous)', 'NYC District')"),
    ]:
        cube = spark.sql(sql)
        cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(table_path("gold", name))
        res = spark.read.format("delta").load(table_path("gold", name))
        print(f"\n=== {name} : {res.count()} lignes (toutes les combinaisons) — extrait {show_where} ===")
        res.filter(show_where).orderBy(*res.columns[:3]).show(60, truncate=False)


if __name__ == "__main__":
    main()
