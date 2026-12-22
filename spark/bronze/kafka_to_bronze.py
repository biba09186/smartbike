"""Job générique Kafka -> Delta Bronze (Structured Streaming).

Bronze = données BRUTES, sans perte : le message Kafka est stocké tel quel (payload texte),
avec ses coordonnées Kafka (topic, partition, offset), l'horodatage d'ingestion et la source.

Garanties :
- sans perte : failOnDataLoss=true + checkpoint (les offsets sont repris après un crash) ;
- sans doublon : le sink Delta de Structured Streaming est idempotent par micro-batch
  (identifiant de batch enregistré dans le journal Delta) => exactly-once Kafka -> Bronze.

Rejeu Kappa : supprimer le checkpoint et relancer => tout le topic est relu depuis 'earliest'.

Usage :
  continu : spark-submit kafka_to_bronze.py --topic station_status --table station_status --source gbfs
  batch   : spark-submit kafka_to_bronze.py --topic trips --table trips --source citibike --once
"""
import argparse

from pyspark.sql import functions as F

from spark.common.spark_session import KAFKA_BOOTSTRAP, checkpoint_path, get_spark, table_path
from spark.common.streaming import add_trigger_args, mode_label, with_trigger
from spark.rgpd import pseudo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--source", required=True)
    ap.add_argument("--max-offsets", default="500000", help="débit max par micro-batch (backpressure)")
    add_trigger_args(ap)
    args = ap.parse_args()

    spark = get_spark(f"bronze_{args.table}")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )

    bronze = raw.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("payload"),
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
        F.lit(args.source).alias("source"),
    ).withColumn("ingestion_date", F.to_date("ingestion_ts"))

    # RGPD (protection dès la conception) : seule exception au « brut sans perte ». Les abonnés sont
    # pseudonymisés et minimisés AVANT d'être écrits : noms, e-mails, téléphones n'entrent jamais dans le lakehouse.
    if pseudo.TOPIC in args.topic.split(","):
        bronze = pseudo.protect(bronze, pseudo.secret())

    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path(f"bronze_{args.table}"))
        .partitionBy("ingestion_date")
        .queryName(f"bronze_{args.table}")
    )
    query = with_trigger(writer, args).start(table_path("bronze", args.table))
    print(f"[bronze] {args.topic} -> {table_path('bronze', args.table)} | mode {mode_label(args)}", flush=True)
    query.awaitTermination()
    print(f"[bronze] terminé : {query.lastProgress and query.lastProgress.get('numInputRows')} lignes "
          f"dans le dernier micro-batch", flush=True)


if __name__ == "__main__":
    main()
