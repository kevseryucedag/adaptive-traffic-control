# Spark imajı + Kafka bağlayıcı jar'ları (çalışırken internetten indirmesin diye imaja gömülür)
ARG SPARK_IMAGE
FROM ${SPARK_IMAGE}

ARG SPARK_VERSION
ARG SCALA_VERSION=2.12
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL_VERSION=2.11.1
ARG MAVEN=https://repo1.maven.org/maven2

USER root

ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/${COMMONS_POOL_VERSION}/commons-pool2-${COMMONS_POOL_VERSION}.jar /opt/spark/jars/

# Streaming checkpoint klasörü (spark kullanıcısı yazabilsin)
RUN mkdir -p /opt/checkpoints && chown -R spark:spark /opt/checkpoints

COPY app /opt/app
WORKDIR /opt/app
USER spark