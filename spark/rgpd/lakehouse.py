"""Opérations RGPD sur le lakehouse Delta (MinIO).

  purge-bronze               : une seule fois, pseudonymise les abonnés écrits EN CLAIR dans Bronze
                               avant la mise en place de la protection, puis détruit les anciens fichiers.
  erase --subscriber-key K   : droit à l'effacement (article 17) : supprime toutes les lignes d'un
                               abonné dans Bronze et Silver, puis détruit les anciens fichiers.
  audit                      : vérifie qu'aucune donnée directement identifiante n'est présente.

Pourquoi VACUUM ? Un DELETE Delta n'efface rien physiquement : il écrit de nouveaux fichiers sans
les lignes visées, et les anciens restent lisibles par « voyage dans le temps » (versionAsOf).
VACUUM RETAIN 0 HOURS supprime ces anciens fichiers : la donnée n'est plus récupérable.
À lancer quand aucun autre job n'écrit dans ces tables (Airflow : une tâche à la fois).

  spark-submit spark/rgpd/lakehouse.py erase --subscriber-key <clé>
"""
import argparse
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path
from spark.rgpd import pseudo

BRONZE = table_path("bronze", "referentiel_cdc")
SILVER = table_path("silver", "subscribers")
IDENTIFYING = r'"(first_name|last_name|email|phone|subscriber_id|home_lat|home_lon|birth_year)"'


def read_all(df) -> int:
    """Lit vraiment le contenu des fichiers (count() seul peut répondre avec les statistiques Delta)."""
    return df.select(F.sum(F.hash(*df.columns))).first()[0]


def leftover_files(spark, path: str) -> list:
    """Fichiers de données présents sur le disque mais absents de la version actuelle de la table.

    Ce sont eux qui permettent le « voyage dans le temps » : liste vide = aucune ancienne donnée récupérable.
    """
    jvm = spark.sparkContext._jvm
    root = jvm.org.apache.hadoop.fs.Path(path)
    fs = root.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    on_disk, it = set(), fs.listFiles(root, True)
    while it.hasNext():
        f = it.next().getPath().toString()
        if f.endswith(".parquet") and "/_delta_log/" not in f:
            on_disk.add(f.split("://", 1)[-1])
    current = {f.split("://", 1)[-1] for f in spark.read.format("delta").load(path).inputFiles()}
    return sorted(on_disk - current)


def vacuum(spark, path: str) -> None:
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    DeltaTable.forPath(spark, path).vacuum(0)
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")


def exists(spark, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def raw_rows(spark):
    return (spark.read.format("delta").load(BRONZE)
            .filter((F.col("topic") == pseudo.TOPIC)
                    & (F.col("payload").rlike(IDENTIFYING) | F.col("kafka_key").contains("subscriber_id"))))


def purge_bronze(spark) -> None:
    n = raw_rows(spark).count()
    print(f"[rgpd] Bronze : {n} messages d'abonnés encore en clair", flush=True)
    if n:
        key = pseudo.secret()
        cond = (F.col("topic") == pseudo.TOPIC) & F.col("kafka_key").contains("subscriber_id")
        DeltaTable.forPath(spark, BRONZE).update(condition=cond, set={
            "payload": pseudo.mask_payload(F.col("payload"), key),
            "kafka_key": pseudo.mask_key(F.col("kafka_key"), key)})
        vacuum(spark, BRONZE)
    audit(spark)


def erase(spark, key: str) -> None:
    in_bronze = (F.col("topic") == pseudo.TOPIC) & (F.get_json_object("kafka_key", "$.subscriber_key") == key)
    before = {"bronze": spark.read.format("delta").load(BRONZE).filter(in_bronze).count(),
              "silver": spark.read.format("delta").load(SILVER).filter(F.col("subscriber_key") == key).count()
              if exists(spark, SILVER) else 0}
    print(f"[rgpd] abonné {key[:12]}… : {before['bronze']} message(s) dans Bronze, "
          f"{before['silver']} ligne(s) dans Silver", flush=True)
    # supprimer, puis détruire les anciens fichiers des DEUX tables, même si la ligne a déjà été
    # supprimée par le flux CDC (sinon elle resterait lisible par « voyage dans le temps »)
    for name, path, cond in [("bronze", BRONZE, in_bronze), ("silver", SILVER, F.col("subscriber_key") == key)]:
        if not exists(spark, path):
            continue
        t = DeltaTable.forPath(spark, path)
        if before[name]:
            t.delete(cond)
        vacuum(spark, path)
        left = leftover_files(spark, path)
        if left:
            sys.exit(f"[rgpd] ⚠ {name} : {len(left)} ancien(s) fichier(s) encore présent(s)")
        print(f"[rgpd] {name} : 0 ancien fichier sur le disque, les versions passées ne sont plus récupérables", flush=True)
    after = {"bronze": spark.read.format("delta").load(BRONZE).filter(in_bronze).count(),
             "silver": spark.read.format("delta").load(SILVER).filter(F.col("subscriber_key") == key).count()
             if exists(spark, SILVER) else 0}
    print(f"[rgpd] après effacement : {after}", flush=True)
    if any(after.values()):
        sys.exit("[rgpd] ÉCHEC : des lignes de l'abonné subsistent")
    print("[rgpd] effacement terminé ✅", flush=True)


def audit(spark) -> None:
    n = raw_rows(spark).count()
    print(f"[rgpd] audit Bronze : {n} message(s) contenant un identifiant direct "
          f"(nom, e-mail, téléphone, id, position, année de naissance)", flush=True)
    if exists(spark, SILVER):
        df = spark.read.format("delta").load(SILVER)
        print(f"[rgpd] audit Silver : colonnes = {df.columns}", flush=True)
        # k-anonymat : taille du plus petit groupe d'abonnés partageant les mêmes quasi-identifiants
        groups = df.groupBy("age_band", "home_zone", "plan").count()
        k = groups.agg(F.min("count")).first()[0]
        small = groups.filter("count < 5").agg(F.sum("count")).first()[0] or 0
        print(f"[rgpd] k-anonymat (âge, zone, formule) : plus petit groupe = {k} ; "
              f"{small} abonné(s) dans des groupes de moins de 5", flush=True)
    if n:
        sys.exit(1)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("purge-bronze")
    e = sub.add_parser("erase")
    e.add_argument("--subscriber-key", required=True)
    sub.add_parser("audit")
    args = ap.parse_args()
    spark = get_spark(f"rgpd_{args.cmd}")
    {"purge-bronze": lambda: purge_bronze(spark), "audit": lambda: audit(spark),
     "erase": lambda: erase(spark, args.subscriber_key)}[args.cmd]()


if __name__ == "__main__":
    main()
