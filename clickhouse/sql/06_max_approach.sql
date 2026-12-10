-- En dolu yaklaşım göstergesi (docs/contracts.md v1.5, Bölüm 7-8).
-- Var olan kurulumlarda metrics tablosuna yeni sütunlar eklenir; Kafka tablosu ve MV yeni alanlarla
-- yeniden kurulur (Kafka tüketici grubu aynı kaldığı için okunmamış mesajlar kaybolmaz).
-- Tüm komutlar tekrar çalıştırmaya uygundur.

ALTER TABLE metrics ADD COLUMN IF NOT EXISTS max_approach_occupancy_pct Nullable(Float64) AFTER side_occupancy_pct;
ALTER TABLE metrics ADD COLUMN IF NOT EXISTS max_approach LowCardinality(String) AFTER max_approach_occupancy_pct;
ALTER TABLE metrics ADD COLUMN IF NOT EXISTS max_approach_detector LowCardinality(String) AFTER max_approach;

DROP VIEW IF EXISTS metrics_mv;
DROP TABLE IF EXISTS metrics_queue;

CREATE TABLE metrics_queue
(
    run_id String, junction_id String, window_start Float64, window_end Float64,
    avg_queue_veh Float64, max_queue_veh Int32,
    avg_wait_s Nullable(Float64), avg_accum_wait_s Nullable(Float64), avg_speed_mps Nullable(Float64),
    avg_occupancy_pct Float64, main_occupancy_pct Float64, side_occupancy_pct Nullable(Float64),
    max_approach_occupancy_pct Nullable(Float64), max_approach String, max_approach_detector String,
    level String, active_program String, record_count Int32, expected_count Int32,
    t0_max Int64, t1 Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{{KAFKA_BROKER}}',
         kafka_topic_list = '{{TOPIC_METRICS}}',
         kafka_group_name = 'clickhouse_metrics',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW metrics_mv TO metrics AS
SELECT run_id, junction_id, window_start, window_end, avg_queue_veh, max_queue_veh,
       avg_wait_s, avg_accum_wait_s, avg_speed_mps, avg_occupancy_pct, main_occupancy_pct,
       side_occupancy_pct, max_approach_occupancy_pct, max_approach, max_approach_detector,
       level, active_program, record_count, expected_count, t0_max, t1
FROM metrics_queue
WHERE length(_error) = 0 AND run_id != '';