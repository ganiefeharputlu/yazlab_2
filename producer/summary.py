"""Koşu sonu özeti: SUMO'nun tripinfo çıktısından ve koşu boyunca toplanan kuyruktan
analysis/ betiklerinin beklediği runs.csv satırını üretir.

Sütunlar analysis/metrics.py ile aynıdır:
  avg_wait        araç başına ortalama bekleme süresi (sn)
  avg_queue       K1-K3 şeritlerinde ortalama duran araç sayısı (şerit başına, saniye ortalaması)
  avg_travel_time araç başına ortalama yolculuk süresi (sn)
  throughput      koşu boyunca hedefe ulaşan araç sayısı (koşu 1 saat olduğu için araç/saat)
  avg_speed       araç başına ortalama hız (yol uzunluğu / yolculuk süresi, m/sn)
  stops           araç başına durma sayısı
"""

import csv
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import config

COLUMNS = ["run_id", "scenario", "mode", "seed", "avg_wait", "avg_queue", "avg_travel_time",
           "throughput", "avg_speed", "stops"]


def build_summary(tripinfo_path: Path, avg_queue: float) -> dict:
    trips = list(ET.parse(tripinfo_path).getroot().iter("tripinfo"))
    n = len(trips) or 1
    wait = sum(float(t.get("waitingTime")) for t in trips) / n
    travel = sum(float(t.get("duration")) for t in trips) / n
    speed = sum(float(t.get("routeLength")) / max(float(t.get("duration")), 1.0) for t in trips) / n
    stops = sum(int(t.get("waitingCount")) for t in trips) / n
    return {
        "run_id": config.RUN_ID, "scenario": config.SCENARIO, "mode": config.CONTROL_MODE,
        "seed": config.SEED, "avg_wait": round(wait, 2), "avg_queue": round(avg_queue, 3),
        "avg_travel_time": round(travel, 2), "throughput": len(trips), "avg_speed": round(speed, 3),
        "stops": round(stops, 3),
    }


def append_csv(row: dict, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)


def insert_clickhouse(row: dict):
    try:
        import clickhouse_connect
        client = clickhouse_connect.get_client(
            host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT, username=config.CLICKHOUSE_USER,
            password=config.CLICKHOUSE_PASSWORD, database=config.CLICKHOUSE_DB)
        client.insert(
            "run_summary",
            [[row["run_id"], row["scenario"], row["mode"], row["seed"], row["avg_wait"], row["avg_queue"],
              row["avg_travel_time"], row["avg_speed"], row["throughput"],
              round(row["stops"] * row["throughput"]), datetime.now(timezone.utc)]],
            column_names=["run_id", "scenario", "mode", "seed", "avg_wait_time", "avg_queue_length",
                          "avg_travel_time", "avg_speed", "throughput", "total_stops", "created_at"])
    except Exception as exc:
        print(f"[uyari] run_summary ClickHouse'a yazilamadi: {exc}")
