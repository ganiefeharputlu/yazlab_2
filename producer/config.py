"""Producer ayarları. Hepsi ortam değişkenlerinden okunur; kod içine gömülmez."""

import os
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Koşu bilgileri
SCENARIO = os.getenv("SCENARIO", "normal")            # normal / yogun / kapasite_azalmasi
CONTROL_MODE = os.getenv("CONTROL_MODE", "fixed")     # fixed / adaptive
SEED = int(os.getenv("SEED", "1"))
RUN_ID = os.getenv("RUN_ID") or f"{SCENARIO}-{CONTROL_MODE}-s{SEED}-{datetime.now():%Y%m%d%H%M%S}"

# SUMO
SUMO_BINARY = os.getenv("SUMO_BINARY", "sumo")        # arayüz için: sumo-gui
SUMO_CFG = Path(os.getenv("SUMO_CFG", ROOT / "sumo" / f"{SCENARIO}.sumocfg"))
INTERSECTIONS_FILE = Path(os.getenv("INTERSECTIONS_FILE", ROOT / "sumo" / "intersections.json"))
DURATION_S = int(os.getenv("DURATION_S", "3600"))

# Hız: gerçek 1 saniyede kaç simülasyon saniyesi geçsin. 0 = beklemeden, olabildiğince hızlı
SPEED = float(os.getenv("SPEED", "5"))
# Başlamadan önce kaç saniye beklensin (Docker'da Spark'ın hazır olması için)
START_DELAY_S = int(os.getenv("START_DELAY_S", "0"))

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic.raw")
TOPIC_DECISIONS = os.getenv("TOPIC_DECISIONS", "signal.decisions")

# Sinyal planları (sumo/tls_plans.add.xml)
FIXED_PROGRAM = os.getenv("FIXED_PROGRAM", "sabit")

# ClickHouse: uygulanan kararlar ve gecikme kaydı için (docker compose ile aynı varsayılanlar)
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "traffic")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "traffic_dev")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "traffic")

# 1 ise Kafka'ya göndermez, örnek kayıtları ekrana yazar (deneme için)
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"
# 0 ise Kafka'ya göndermez ve ekrana da yazmaz (sabit zamanlı deney koşuları için: kontrol yok, hat gerekmez)
KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "1") == "1" and not DRY_RUN

# Koşu sonu çıktıları: results/runs.csv (özet) ve results/raw/<run_id>/ (SUMO çıktıları)
RESULTS_DIR = Path(os.getenv("RESULTS_DIR", ROOT / "results"))
# 0 ise koşu özeti ClickHouse'a yazılmaz
SUMMARY_TO_CLICKHOUSE = os.getenv("SUMMARY_TO_CLICKHOUSE", "1") == "1"
