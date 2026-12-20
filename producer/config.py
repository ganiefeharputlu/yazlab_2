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

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC_RAW = os.getenv("TOPIC_RAW", "traffic.raw")

# 1 ise Kafka'ya göndermez, örnek kayıtları ekrana yazar (deneme için)
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"
