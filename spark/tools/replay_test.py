"""Rejeu Kappa MESURÉ : relire un topic Kafka depuis l'offset 0 et comparer avec Bronze.

Kafka garde tout (rétention illimitée) : on doit pouvoir reconstruire le lakehouse en relisant le
journal. Ce test relit le topic dans une table neuve (lakehouse/_replay/<topic>), chronomètre, puis
vérifie, sur la plage d'offsets relue :
  - perte    : messages relus absents de Bronze (doit être 0) ;
  - doublons : un même (partition, offset) écrit plusieurs fois dans Bronze (doit être 0 : exactly-once) ;
  - contenu  : même payload pour chaque (partition, offset).

  spark-submit spark/tools/replay_test.py --topic station_status --bronze station_status
"""
import argparse
import time

from pyspark.sql import functions as F

from spark.common.spark_session import KAFKA_BOOTSTRAP, LAKE, get_spark, table_path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--bronze", required=True, help="nom de la table Bronze d'origine")
    ap.add_argument("--keep", action="store_true", help="garder la table rejouée (sinon supprimée)")
    args = ap.parse_args()
    spark = get_spark(f"replay_{args.topic}")
    target, ckpt = f"{LAKE}/_replay/{args.topic}", f"{LAKE}/_replay/_checkpoints/{args.topic}"

    t0 = time.time()
    q = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribe", args.topic).option("startingOffsets", "earliest")
         .option("maxOffsetsPerTrigger", 2_000_000).load()
         .select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                 F.col("value").cast("string").alias("payload"))
         .writeStream.format("delta").option("checkpointLocation", ckpt)
         .trigger(availableNow=True).start(target))
    q.awaitTermination()
    seconds = time.time() - t0

    replay = spark.read.format("delta").load(target)
    n = replay.count()
    ranges = replay.groupBy("kafka_partition").agg(F.min("kafka_offset").alias("lo"), F.max("kafka_offset").alias("hi"))
    bronze = (spark.read.format("delta").load(table_path("bronze", args.bronze))
              .filter(F.col("topic") == args.topic)
              .join(F.broadcast(ranges), "kafka_partition")
              .filter(F.col("kafka_offset").between(F.col("lo"), F.col("hi")))
              .select("kafka_partition", "kafka_offset", F.col("payload").alias("bronze_payload")))
    keys = ["kafka_partition", "kafka_offset"]
    lost = replay.join(bronze, keys, "left_anti").count()
    dups = bronze.groupBy(keys).count().filter("count > 1").count()
    diff = (replay.join(bronze.dropDuplicates(keys), keys)
            .filter(F.col("payload") != F.col("bronze_payload")).count())
    print(f"[rejeu] topic {args.topic} : {n} messages relus en {seconds:.0f} s "
          f"({n / max(seconds, 1):,.0f} messages/s)", flush=True)
    print(f"[rejeu] comparaison avec bronze/{args.bronze} : perdus = {lost}, doublons = {dups}, "
          f"contenu différent = {diff}", flush=True)
    print(f"[rejeu] {'OK ✅ reconstruction identique' if lost == dups == diff == 0 else 'ÉCART ⚠'}", flush=True)

    if not args.keep:
        jvm = spark.sparkContext._jvm
        for p in (target, ckpt):
            path = jvm.org.apache.hadoop.fs.Path(p)
            path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).delete(path, True)


if __name__ == "__main__":
    main()
