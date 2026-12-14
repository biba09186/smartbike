# Image Spark 3.5.3 + Delta Lake 3.2.1 + connecteurs Kafka / S3A (MinIO) / Avro.
# Les JARs sont intégrés à l'image : aucun téléchargement au démarrage des jobs.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

ARG MVN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && \
    curl -fsSLO $MVN/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar && \
    curl -fsSLO $MVN/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar && \
    curl -fsSLO $MVN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $MVN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar && \
    curl -fsSLO $MVN/org/apache/spark/spark-avro_2.12/3.5.3/spark-avro_2.12-3.5.3.jar && \
    curl -fsSLO $MVN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -fsSLO $MVN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar && \
    curl -fsSLO $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSLO $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# API Python de Delta (sans réinstaller pyspark, déjà fourni par l'image)
RUN pip install --no-cache-dir importlib_metadata==8.5.0 pytest==8.3.4 && \
    pip install --no-cache-dir --no-deps delta-spark==3.2.1

# Spark MLlib (numpy, pandas) + client MLflow léger (suivi des modèles)
RUN pip install --no-cache-dir numpy==1.24.4 pandas==2.0.3 mlflow-skinny==2.17.2

USER spark
WORKDIR /opt/smartbike
