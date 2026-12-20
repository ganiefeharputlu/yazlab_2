"""Deneyleri sırayla koşturur: senaryo x mod x seed (varsayılan 3 x 2 x 3 = 18 koşu).

Her koşunun özeti results/runs.csv dosyasına eklenir (analysis/run_analysis.py bu dosyayı okur).
Yarıda kalırsa tekrar çalıştırınca runs.csv'de olan koşuları atlar, kaldığı yerden devam eder.

  - Sabit zamanlı koşular: kontrol olmadığı için Kafka/Spark gerekmez, beklemeden koşar (~15 sn).
  - Adaptif koşular: tüm hat çalışır (docker compose up -d), karar servisi bu betik tarafından
    başlatılır. SPEED=5 ile bir koşu ~12 dk sürer.

Kullanım (repo kökünde, docker compose ayakta):
    python experiments/run_all.py
    python experiments/run_all.py --scenarios yogun --modes adaptive --seeds 1
"""

import argparse
import csv
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable


def done_runs(runs_csv: Path) -> set:
    if not runs_csv.exists():
        return set()
    with open(runs_csv, encoding="utf-8") as f:
        return {(r["scenario"], r["mode"], int(r["seed"])) for r in csv.DictReader(f)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--scenarios", nargs="+", default=["normal", "yogun", "kapasite_azalmasi"])
    p.add_argument("--modes", nargs="+", default=["fixed", "adaptive"])
    p.add_argument("--seeds", nargs="+", type=int, default=[1, 2, 3])
    p.add_argument("--adaptive-speed", default="5", help="adaptif koşularda SPEED")
    p.add_argument("--pause", type=int, default=30, help="adaptif koşular arası bekleme (sn), Spark pencereleri kapansın")
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--no-controller", action="store_true", help="karar servisi zaten çalışıyorsa (ör. docker compose)")
    args = p.parse_args()

    runs_csv = Path(args.results) / "runs.csv"
    finished = done_runs(runs_csv)
    plan = [(sc, m, s) for m in args.modes for sc in args.scenarios for s in args.seeds
            if (sc, m, s) not in finished]
    print(f"{len(plan)} koşu yapılacak ({len(finished)} tanesi daha önce bitmiş, atlanıyor).", flush=True)
    if not plan:
        return

    controller = None
    if any(m == "adaptive" for _, m, _ in plan) and not args.no_controller:
        controller = subprocess.Popen([PY, "-u", "service.py"], cwd=ROOT / "controller")
        time.sleep(5)

    try:
        for i, (scenario, mode, seed) in enumerate(plan, 1):
            env = dict(os.environ, SCENARIO=scenario, CONTROL_MODE=mode, SEED=str(seed),
                       RESULTS_DIR=args.results)
            env.pop("RUN_ID", None)
            if mode == "fixed":
                env.update(KAFKA_ENABLED="0", SPEED="0")
            else:
                env.update(KAFKA_ENABLED="1", SPEED=args.adaptive_speed)
            print(f"\n=== [{i}/{len(plan)}] {scenario} / {mode} / seed {seed} ===", flush=True)
            start = time.time()
            rc = subprocess.call([PY, "-u", str(ROOT / "producer" / "producer.py")], env=env)
            print(f"=== bitti: kod={rc}, {time.time() - start:.0f} sn ===", flush=True)
            if rc != 0:
                print("Koşu başarısız, durduruluyor. Sorunu düzeltip betiği tekrar çalıştır; kaldığı yerden devam eder.")
                sys.exit(rc)
            if mode == "adaptive" and i < len(plan):
                time.sleep(args.pause)
    finally:
        if controller is not None:
            controller.terminate()

    print(f"\nTüm koşular bitti. Sonuçlar: {runs_csv}")
    print("Analiz için: python analysis/run_analysis.py --input", runs_csv)


if __name__ == "__main__":
    main()
