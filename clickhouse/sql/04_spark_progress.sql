-- İşlenen kayıt/saniye (proje dokümanı Bölüm 8, sistem metriği) — docs/contracts.md Bölüm 12.
-- Spark her mikro-batch'in ilerleme bilgisini spark.progress topic'ine yazar; ClickHouse buradan alır.

CREATE TABLE IF NOT EXISTS spark_progress
(
    run_id                LowCardinality(String),
    batch_id              Int64,
    ts                    Int64,                 -- batch başlangıcı (epoch ms)
    num_input_rows        Int64,
    input_rows_per_s      Nullable(Float64),
    processed_rows_per_s  Nullable(Float64),
    trigger_ms            Nullable(Int64),       -- batch'in toplam süresi
    watermark_sim_s       Nullable(Float64),     -- watermark (simülasyon saniyesi)
    ingested_at           DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, batch_id);

CREATE TABLE IF NOT EXISTS spark_progress_queue
(
    run_id String, batch_id Int64, ts Int64, num_input_rows Int64,
    input_rows_per_s Nullable(Float64), processed_rows_per_s Nullable(Float64),
    trigger_ms Nullable(Int64), watermark_sim_s Nullable(Float64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{{KAFKA_BROKER}}',
         kafka_topic_list = '{{TOPIC_SPARK_PROGRESS}}',
         kafka_group_name = 'clickhouse_spark_progress',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS spark_progress_mv TO spark_progress AS
SELECT run_id, batch_id, ts, num_input_rows, input_rows_per_s, processed_rows_per_s,
       trigger_ms, watermark_sim_s
FROM spark_progress_queue
WHERE length(_error) = 0 AND run_id != '';