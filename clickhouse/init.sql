-- ClickHouse tablo şeması (TASLAK: veri sözleşmesi arkadaşla netleşince güncellenir)
-- Bu dosya ClickHouse İLK kez başladığında otomatik çalışır.

CREATE DATABASE IF NOT EXISTS traffic;

-- 1) Spark'ın pencere özetleri: her kavşak için kısa zaman penceresinde trafik göstergeleri
CREATE TABLE IF NOT EXISTS traffic.traffic_metrics
(
    window_start    DateTime64(3),
    window_end      DateTime64(3),
    run_id          String,
    scenario        LowCardinality(String),   -- normal / yogun / kapasite_azalmasi
    mode            LowCardinality(String),   -- fixed / adaptive
    seed            UInt16,
    intersection_id LowCardinality(String),   -- K1, K2, K3
    queue_length    Float32,                  -- kuyruktaki (duran) araç sayısı
    avg_wait_time   Float32,                  -- ortalama bekleme süresi (sn)
    avg_speed       Float32,                  -- ortalama hız (m/sn)
    occupancy       Float32,                  -- doluluk (0-1)
    vehicle_count   UInt32,
    record_count    UInt32,                   -- pencerede işlenen kayıt sayısı
    processed_at    DateTime64(3)             -- Spark'ın özeti ürettiği an
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, window_start);

-- 2) Karar servisinin kararları: ışık planı ne zaman, neden değişti
CREATE TABLE IF NOT EXISTS traffic.signal_decisions
(
    decided_at      DateTime64(3),
    applied_at      Nullable(DateTime64(3)),  -- SUMO'da uygulandığı an
    run_id          String,
    scenario        LowCardinality(String),
    mode            LowCardinality(String),
    intersection_id LowCardinality(String),
    level           LowCardinality(String),   -- dusuk / orta / yuksek
    from_program    LowCardinality(String),
    to_program      LowCardinality(String),
    reason          String
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, decided_at);

-- 3) Uçtan uca gecikme: veri üretiminden kararın uygulanmasına kadar geçen süre
CREATE TABLE IF NOT EXISTS traffic.latency_log
(
    run_id          String,
    intersection_id LowCardinality(String),
    event_time      DateTime64(3),            -- producer'ın veriyi ürettiği an
    spark_time      DateTime64(3),            -- Spark'ın işlediği an
    decided_at      DateTime64(3),            -- karar anı
    applied_at      DateTime64(3),            -- SUMO'da uygulama anı
    e2e_latency_ms  UInt32                    -- applied_at - event_time (ms)
)
ENGINE = MergeTree
ORDER BY (run_id, intersection_id, event_time);

-- 4) Hat sağlığı: saniyede işlenen kayıt, veri akışının sürekliliği
CREATE TABLE IF NOT EXISTS traffic.pipeline_stats
(
    ts                  DateTime64(3),
    run_id              String,
    records_per_second  Float32,
    batch_rows          UInt32
)
ENGINE = MergeTree
ORDER BY (run_id, ts);

-- 5) Koşu sonu özeti: sabit/adaptif karşılaştırma tablosunun ham verisi
CREATE TABLE IF NOT EXISTS traffic.run_summary
(
    run_id           String,
    scenario         LowCardinality(String),
    mode             LowCardinality(String),
    seed             UInt16,
    avg_wait_time    Float32,
    avg_queue_length Float32,
    avg_travel_time  Float32,
    avg_speed        Float32,
    throughput       UInt32,                  -- hedefe ulaşan araç sayısı
    total_stops      UInt32,
    created_at       DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (scenario, mode, seed);
