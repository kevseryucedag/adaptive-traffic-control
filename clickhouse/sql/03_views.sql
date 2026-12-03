-- Gecikme ölçüleri (docs/contracts.md Bölüm 11). Ayrı tablo değil, applied tablosu üzerinde görünüm.
CREATE VIEW IF NOT EXISTS latency AS
SELECT
    run_id,
    command_id,
    junction_id,
    new_program_id,
    applied,
    t3 - t0                                AS e2e_ms,           -- uçtan uca gecikme
    t1 - t0                                AS spark_ms,         -- analiz katmanı
    t2 - t1                                AS decision_ms,      -- kontrol katmanı
    t3 - t2                                AS apply_ms,         -- Kafka + döngü sonu beklemesi
    received_sim_time - window_end         AS pipeline_sim_lag_s,
    sim_time_applied - received_sim_time   AS cycle_wait_s
FROM applied;