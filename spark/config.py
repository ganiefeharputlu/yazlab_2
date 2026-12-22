"""Spark işinin ayarları: hepsi ortam değişkeninden okunur, koda gömülü değer yoktur.

Değerler docker-compose.yml üzerinden (.env dosyasından) gelir; varsayılanlar
yalnızca bilgisayarda doğrudan çalıştırırken işe yarar.
"""

import os


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# Kafka
KAFKA_BOOTSTRAP = _env("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = _env("TOPIC_RAW", "traffic.raw")
TOPIC_METRICS = _env("TOPIC_METRICS", "traffic.metrics")
# "latest": sadece iş çalışırken gelen veriyi işle; "earliest": topic'in başından başla
STARTING_OFFSETS = _env("STARTING_OFFSETS", "latest")

# Pencere ayarları (Spark zaman ifadesi: "10 seconds")
WINDOW_DURATION = _env("WINDOW_DURATION", "20 seconds")
SLIDE_DURATION = _env("SLIDE_DURATION", "10 seconds")      # pencereden kısa olduğu için pencereler üst üste biner
WATERMARK = _env("WATERMARK", "5 seconds")                 # geç gelen veriye tanınan süre

# Mikro-grup aralığı: Spark yeni veriyi ne sıklıkla işler
TRIGGER_INTERVAL = _env("TRIGGER_INTERVAL", "5 seconds")

# ClickHouse
CLICKHOUSE_HOST = _env("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(_env("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = _env("CLICKHOUSE_USER", "traffic")
CLICKHOUSE_PASSWORD = _env("CLICKHOUSE_PASSWORD", "traffic_dev")
CLICKHOUSE_DB = _env("CLICKHOUSE_DB", "traffic")

# Akış kontrol noktası (konteyner içinde; konteyner yeniden yaratılınca sıfırlanır)
CHECKPOINT_DIR = _env("CHECKPOINT_DIR", "/tmp/checkpoints/traffic-metrics")
