-- Kalıcı tablolar (docs/contracts.md Bölüm 6, 8, 9, 11, 12).
-- Alan adları ve tipleri sözleşmedeki mesaj şemalarıyla birebir aynıdır.

-- traffic.raw → her dedektör, her simülasyon saniyesi
CREATE TABLE IF NOT EXISTS raw_measurements
(
    run_id          LowCardinality(String),
    seq             UInt64,
    junction_id     LowCardinality(String),
    detector_id     LowCardinality(String),
    approach        LowCardinality(String),
    sim_time        Float64,
    t0              Int64,
    active_program  LowCardinality(String),
    tl_phase        Int32,
    vehicle_count   Int32,
    halting_veh     Int32,
    jam_length_m    Float64,
    occupancy_pct   Float64,
    mean_speed_mps  Nullable(Float64),
    wait_s          Nullable(Float64),
    accum_wait_s    Nullable(Float64),
    ingested_at     DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, detector_id, sim_time);

-- traffic.metrics → her kavşak, her pencere
CREATE TABLE IF NOT EXISTS metrics
(
    run_id              LowCardinality(String),
    junction_id         LowCardinality(String),
    window_start        Float64,
    window_end          Float64,
    avg_queue_veh       Float64,
    max_queue_veh       Int32,
    avg_wait_s          Nullable(Float64),
    avg_accum_wait_s    Nullable(Float64),
    avg_speed_mps       Nullable(Float64),
    avg_occupancy_pct   Float64,
    main_occupancy_pct  Float64,
    side_occupancy_pct  Nullable(Float64),
    level               LowCardinality(String),
    active_program      LowCardinality(String),
    record_count        Int32,
    expected_count      Int32,
    t0_max              Int64,
    t1                  Int64,
    ingested_at         DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, window_start);

-- signal.commands → karar servisinin plan değiştirme kararları
CREATE TABLE IF NOT EXISTS decisions
(
    run_id          LowCardinality(String),
    command_id      String,
    junction_id     LowCardinality(String),
    old_program_id  LowCardinality(String),
    new_program_id  LowCardinality(String),
    reason          LowCardinality(String),
    trigger         String,          -- JSON nesnesi metin olarak saklanır
    window_end      Float64,
    t0              Int64,
    t1              Int64,
    t2              Int64,
    ingested_at     DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, t2);

-- signal.applied → sim runner'ın SUMO'da uyguladığı komutlar (gecikme ölçümünün bitişi, t3)
CREATE TABLE IF NOT EXISTS applied
(
    run_id             LowCardinality(String),
    command_id         String,
    junction_id        LowCardinality(String),
    old_program_id     LowCardinality(String),
    new_program_id     LowCardinality(String),
    applied            Bool,
    error              Nullable(String),
    window_end         Float64,
    received_sim_time  Float64,
    sim_time_applied   Float64,
    t0                 Int64,
    t1                 Int64,
    t2                 Int64,
    t3                 Int64,
    ingested_at        DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, junction_id, t3);

-- Deney koşuları (deney koşturucu doğrudan yazar; koşu başında 'running', sonunda 'finished' satırı)
CREATE TABLE IF NOT EXISTS runs
(
    run_id        String,
    scenario      LowCardinality(String),
    seed          UInt32,
    control_mode  LowCardinality(String),
    sim_speed     Float32,
    status        LowCardinality(String),
    started_at    DateTime64(3),
    ended_at      Nullable(DateTime64(3)),
    updated_at    DateTime64(3) DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY run_id;