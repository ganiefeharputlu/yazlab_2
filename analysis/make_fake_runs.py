"""SAHTE deney sonuçları üretir (3 senaryo x 2 mod x 3 seed = 18 koşu).

Yalnızca analiz betiğini denemek içindir; bu sayılar gerçek simülasyon sonucu DEĞİLDİR.
Üretilen dosyada `fake=1` sütunu bulunur; analiz betiği bunu görünce tüm çıktılara
"SAHTE VERİ" uyarısı ekler ve çıktıyı git'e girmeyen klasöre yazar.

Kullanım:  python make_fake_runs.py [--out output_fake/runs_FAKE.csv] [--seed 7]
"""
import argparse
import csv
import os
import random

from metrics import FAKE_FLAG_COLUMN, METRICS, SCENARIO_ORDER

# Sabit süreli kontrolde senaryo başına kabaca makul taban değerler
BASE = {
    "normal":            {"avg_wait": 25, "avg_queue": 4.0,  "avg_travel_time": 120, "throughput": 1800, "avg_speed": 8.0, "stops": 1.5},
    "yogun":             {"avg_wait": 60, "avg_queue": 10.0, "avg_travel_time": 190, "throughput": 2300, "avg_speed": 5.0, "stops": 2.8},
    "kapasite_azalmasi": {"avg_wait": 50, "avg_queue": 8.5,  "avg_travel_time": 175, "throughput": 1500, "avg_speed": 5.5, "stops": 2.5},
}
# Adaptif kontrolün varsayılan kazancı (oran); senaryoya göre değişir
GAIN = {"normal": 0.05, "yogun": 0.20, "kapasite_azalmasi": 0.12}
SEEDS = [1, 2, 3]
NOISE = 0.04  # seed'ler arası yaklaşık %4 oynama


def make_rows(rng):
    better = {m["col"]: m["better"] for m in METRICS}
    rows = []
    for scenario in SCENARIO_ORDER:
        for seed in SEEDS:
            # Aynı seed'in iki modu aynı trafik talebini görür: ortak bir talep oynaması
            demand = rng.gauss(0, NOISE)
            for mode in ("fixed", "adaptive"):
                row = {"scenario": scenario, "mode": mode, "seed": seed}
                for col, base in BASE[scenario].items():
                    gain = GAIN[scenario] if mode == "adaptive" else 0.0
                    gain *= 1 + rng.gauss(0, 0.25)
                    factor = (1 - gain) if better[col] == "lower" else (1 + gain * 0.5)
                    sign = 1 if better[col] == "lower" else -1  # yoğun talep: bekleme artar, hız düşer
                    value = base * factor * (1 + sign * demand + rng.gauss(0, NOISE / 2))
                    row[col] = round(value, 1 if col == "throughput" else 2)
                row[FAKE_FLAG_COLUMN] = 1
                rows.append(row)
    return rows


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default=os.path.join(here, "output_fake", "runs_FAKE.csv"))
    ap.add_argument("--seed", type=int, default=7, help="sahte veri üretiminin tekrarlanabilirliği için")
    args = ap.parse_args()

    rows = make_rows(random.Random(args.seed))
    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print(f"SAHTE {len(rows)} koşu yazıldı: {args.out}")


if __name__ == "__main__":
    main()
