-- Veri akışının sürekliliği ve Spark gecikmesi (docs/contracts.md Bölüm 13).
-- Producer her mesaja koşu içinde 1'den başlayan artan seq verir (Bölüm 6).

-- Koşu başına seq kontrolü: kayıp ve tekrar eden mesajlar
CREATE VIEW IF NOT EXISTS raw_continuity AS
SELECT
    run_id,
    count()                                     AS records,
    uniqExact(seq)                              AS unique_seq,
    max(seq)                                    AS max_seq,
    toInt64(max(seq)) - toInt64(uniqExact(seq)) AS missing_seq,
    toInt64(count()) - toInt64(uniqExact(seq))  AS duplicate_seq,
    round(100 * missing_seq / max_seq, 3)       AS missing_pct
FROM raw_measurements
GROUP BY run_id;

-- Pencere başına kayıt kontrolü ve Spark gecikmesi.
-- SUMO'nun ilk adımı sim_time=1 olduğundan ilk pencerede (0-30) 29 saniyelik veri vardır;
-- beklenen kayıt sayısı buna göre düzeltilir (expected_adj).
CREATE VIEW IF NOT EXISTS window_continuity AS
SELECT
    run_id,
    junction_id,
    window_start,
    window_end,
    record_count,
    toInt32(round(expected_count * (window_end - greatest(window_start, 1)) / (window_end - window_start))) AS expected_adj,
    expected_adj - record_count               AS missing_records,
    record_count < expected_adj               AS incomplete,
    t1 - t0_max                               AS spark_ms,
    toUnixTimestamp64Milli(ingested_at) - t1  AS ingest_ms
FROM metrics;
