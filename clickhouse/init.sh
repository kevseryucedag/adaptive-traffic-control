#!/bin/sh
# ClickHouse şemasını kurar. clickhouse-init servisi her "docker compose up"ta bir kez çalıştırır.
# Tüm komutlar IF NOT EXISTS içerdiği için tekrar çalıştırmak güvenlidir.
# SQL dosyalarındaki {{...}} yer tutucuları .env'den gelen değerlerle doldurulur (kodda sabit değer yok).
set -e

for f in /clickhouse/sql/*.sql; do
  echo "-> $(basename "$f")"
  sed -e "s|{{KAFKA_BROKER}}|${KAFKA_BOOTSTRAP}|g" \
      -e "s|{{TOPIC_RAW}}|${TOPIC_RAW}|g" \
      -e "s|{{TOPIC_METRICS}}|${TOPIC_METRICS}|g" \
      -e "s|{{TOPIC_COMMANDS}}|${TOPIC_COMMANDS}|g" \
      -e "s|{{TOPIC_APPLIED}}|${TOPIC_APPLIED}|g" \
      -e "s|{{TOPIC_SPARK_PROGRESS}}|${TOPIC_SPARK_PROGRESS}|g" \
      "$f" \
  | clickhouse-client --host "${CLICKHOUSE_HOST}" --user "${CLICKHOUSE_USER}" \
      --password "${CLICKHOUSE_PASSWORD}" --database "${CLICKHOUSE_DB}" --multiquery
done

echo "ClickHouse şeması hazır."