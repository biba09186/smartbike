"""Silver abonnés (pseudonymisés) -> Gold : profil AGRÉGÉ des abonnés, publiable (k-anonymat, k = 5).

Silver garde une ligne par abonné (accès restreint). Ce qui est publié pour l'analyse (tableaux de bord)
n'est que des comptages par tranche d'âge, zone et formule. Un groupe de moins de K abonnés pourrait
permettre de reconnaître quelqu'un : sa zone est alors remplacée par « autre » ; si le groupe fusionné
reste sous K, il est supprimé (« suppression des petites cellules »).

  spark-submit spark/gold/subscribers_profile.py
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.common.spark_session import get_spark, table_path

K = 5
SILVER = table_path("silver", "subscribers")
TARGET = table_path("gold", "subscribers_profile")
DIMS = ["age_band", "home_zone", "plan"]


def profile(subscribers: DataFrame, k: int = K) -> DataFrame:
    g = subscribers.groupBy(*DIMS).agg(F.count("*").alias("n"),
                                      F.sum(F.col("consent_marketing").cast("int")).alias("n_consent"))
    big = g.filter(F.col("n") >= k)
    merged = (g.filter(F.col("n") < k).withColumn("home_zone", F.lit("autre"))
              .groupBy(*DIMS).agg(F.sum("n").alias("n"), F.sum("n_consent").alias("n_consent"))
              .filter(F.col("n") >= k))
    return big.unionByName(merged).withColumnRenamed("n", "subscribers")


def main():
    spark = get_spark("gold_subscribers_profile")
    subs = spark.read.format("delta").load(SILVER)
    out = profile(subs).persist()
    out.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(TARGET)
    total, kept = subs.count(), out.agg(F.sum("subscribers")).first()[0] or 0
    print(f"[gold_subscribers_profile] {out.count()} groupes publiés, plus petit = {out.agg(F.min('subscribers')).first()[0]} "
          f"abonnés (k = {K}) | {kept}/{total} abonnés représentés, {total - kept} retirés (petits groupes)", flush=True)


if __name__ == "__main__":
    main()
