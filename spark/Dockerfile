# Spark imajı + Kafka bağlayıcı jar'ları (çalışırken internetten indirmesin diye imaja gömülür)
# Varsayılanlar .env'deki değerlerle aynı; compose build sırasında .env'den gelen değer kullanılır.
ARG SPARK_IMAGE=apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

ARG SPARK_VERSION=3.5.5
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
# config/*.yaml dosyalarını okumak için
RUN pip install --no-cache-dir pyyaml==6.0.2 kafka-python==2.0.2
COPY app /opt/app
WORKDIR /opt/app
USER spark