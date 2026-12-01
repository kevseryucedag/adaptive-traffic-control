-- Kafka Engine: ClickHouse dört topic'i kendisi okur (docs/contracts.md Bölüm 12).
-- Her topic için bir "queue" tablosu (Kafka'dan okur) ve bir materialized view (kalıcı tabloya yazar) vardır.
-- kafka_handle_error_mode = 'stream': bozuk bir mesaj tüketimi durdurmaz; yalnızca o mesaj atlanır.
-- {{...}} değerleri init.sh tarafından .env'den doldurulur.

-- ---- traffic.raw ----
CREATE TABLE IF NOT EXISTS raw_queue
(
    run_id String, seq UInt64, junction_id String, detector_id String, approach String,
    sim_time Float64, t0 Int64, active_program String, tl_phase Int32,
    vehicle_count Int32, halting_veh Int32, jam_length_m Float64, occupancy_pct Float64,
    mean_speed_mps Nullable(Float64), wait_s Nullable(Float64), accum_wait_s Nullable(Float64)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{{KAFKA_BROKER}}',
         kafka_topic_list = '{{TOPIC_RAW}}',
         kafka_group_name = 'clickhouse_raw',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS raw_mv TO raw_measurements AS
SELECT run_id, seq, junction_id, detector_id, approach, sim_time, t0, active_program, tl_phase,
       vehicle_count, halting_veh, jam_length_m, occupancy_pct, mean_speed_mps, wait_s, accum_wait_s
FROM raw_queue
WHERE length(_error) = 0 AND run_id != '';

-- ---- traffic.metrics ----
CREATE TABLE IF NOT EXISTS metrics_queue
(
    run_id String, junction_id String, window_start Float64, window_end Float64,
    avg_queue_veh Float64, max_queue_veh Int32,
    avg_wait_s Nullable(Float64), avg_accum_wait_s Nullable(Float64), avg_speed_mps Nullable(Float64),
    avg_occupancy_pct Float64, main_occupancy_pct Float64, side_occupancy_pct Nullable(Float64),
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

CREATE MATERIALIZED VIEW IF NOT EXISTS metrics_mv TO metrics AS
SELECT run_id, junction_id, window_start, window_end, avg_queue_veh, max_queue_veh,
       avg_wait_s, avg_accum_wait_s, avg_speed_mps, avg_occupancy_pct, main_occupancy_pct,
       side_occupancy_pct, level, active_program, record_count, expected_count, t0_max, t1
FROM metrics_queue
WHERE length(_error) = 0 AND run_id != '';

-- ---- signal.commands ----
CREATE TABLE IF NOT EXISTS commands_queue
(
    run_id String, command_id String, junction_id String,
    old_program_id String, new_program_id String, reason String,
    trigger String, window_end Float64, t0 Int64, t1 Int64, t2 Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{{KAFKA_BROKER}}',
         kafka_topic_list = '{{TOPIC_COMMANDS}}',
         kafka_group_name = 'clickhouse_commands',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS commands_mv TO decisions AS
SELECT run_id, command_id, junction_id, old_program_id, new_program_id, reason,
       trigger, window_end, t0, t1, t2
FROM commands_queue
WHERE length(_error) = 0 AND run_id != '';

-- ---- signal.applied ----
CREATE TABLE IF NOT EXISTS applied_queue
(
    run_id String, command_id String, junction_id String,
    old_program_id String, new_program_id String,
    applied Bool, error Nullable(String),
    window_end Float64, received_sim_time Float64, sim_time_applied Float64,
    t0 Int64, t1 Int64, t2 Int64, t3 Int64
)
ENGINE = Kafka
SETTINGS kafka_broker_list = '{{KAFKA_BROKER}}',
         kafka_topic_list = '{{TOPIC_APPLIED}}',
         kafka_group_name = 'clickhouse_applied',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS applied_mv TO applied AS
SELECT run_id, command_id, junction_id, old_program_id, new_program_id, applied, error,
       window_end, received_sim_time, sim_time_applied, t0, t1, t2, t3
FROM applied_queue
WHERE length(_error) = 0 AND run_id != '';