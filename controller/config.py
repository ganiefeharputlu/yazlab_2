"""Karar servisi ayarları. Hepsi ortam değişkenlerinden okunur."""

import os

from rules import Thresholds

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")
TOPIC_METRICS = os.getenv("TOPIC_METRICS", "traffic.metrics")
TOPIC_DECISIONS = os.getenv("TOPIC_DECISIONS", "signal.decisions")
GROUP_ID = os.getenv("CONTROLLER_GROUP_ID", "karar-servisi")

THRESHOLDS = Thresholds(
    high_queue=float(os.getenv("HIGH_QUEUE", "8")),
    high_wait=float(os.getenv("HIGH_WAIT", "40")),
    low_queue=float(os.getenv("LOW_QUEUE", "5")),
    low_wait=float(os.getenv("LOW_WAIT", "20")),
    high_windows=int(os.getenv("HIGH_WINDOWS", "2")),
    low_windows=int(os.getenv("LOW_WINDOWS", "10")),
    min_hold_windows=int(os.getenv("MIN_HOLD_WINDOWS", "6")),
    fixed_program=os.getenv("FIXED_PROGRAM", "sabit"),
    priority_program=os.getenv("PRIORITY_PROGRAM", "ana_yol"),
)
