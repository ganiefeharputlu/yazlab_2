"""Sahte trafik üreticisi: gerçek SUMO producer hazır olana kadar traffic.raw topic'ini besler.

Örnek (bilgisayarından, Kafka dış kapısı localhost:9094):
    python fake_producer.py --scenario yogun --duration 300 --speed 10

Ayarlar ortam değişkeninden de verilebilir (komut satırı bunların üstündedir).
"""

import argparse
import json
import os
import sys
import time

from confluent_kafka import Producer

from generator import FakeTraffic
from profiles import SCENARIOS


def parse_args():
    env = os.environ.get
    p = argparse.ArgumentParser(description="Sahte trafik verisini Kafka'ya gönderir")
    p.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "localhost:9094"),
                   help="Kafka adresi (konteyner içinden: kafka:9092)")
    p.add_argument("--topic", default=env("TOPIC_RAW", "traffic.raw"))
    p.add_argument("--run-id", default=env("RUN_ID", f"fake-{int(time.time())}"))
    p.add_argument("--scenario", default=env("SCENARIO", "normal"), choices=list(SCENARIOS))
    p.add_argument("--mode", default=env("CONTROL_MODE", "fixed"), choices=["fixed", "adaptive"])
    p.add_argument("--seed", type=int, default=int(env("SEED", "1")))
    p.add_argument("--duration", type=int, default=int(env("DURATION_S", "600")),
                   help="Simülasyon süresi (sn)")
    p.add_argument("--speed", type=float, default=float(env("SPEED", "1")),
                   help="Hız çarpanı: 1 = gerçek zaman, 10 = 10 kat hızlı, 0 = beklemeden")
    return p.parse_args()


def main():
    # Windows konsolunda Türkçe karakterler bozulmasın
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    args = parse_args()
    traffic = FakeTraffic(args.run_id, args.scenario, args.mode, args.seed, args.duration)
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    stats = {"sent": 0, "failed": 0}

    def on_delivery(err, _msg):
        if err is not None:
            stats["failed"] += 1
            print(f"[HATA] teslim edilemedi: {err}", file=sys.stderr)

    print(f"Başlıyor: run_id={args.run_id} senaryo={args.scenario} mod={args.mode} "
          f"seed={args.seed} süre={args.duration}sn hız=x{args.speed} -> {args.bootstrap}/{args.topic}")
    started = time.time()
    try:
        for sim_time in range(args.duration):
            for record in traffic.step(sim_time):
                producer.produce(args.topic, key=record["intersection_id"],
                                 value=json.dumps(record), on_delivery=on_delivery)
                stats["sent"] += 1
            producer.poll(0)
            if sim_time % 30 == 0:
                print(f"  sim_time={sim_time:>4}sn  gönderilen={stats['sent']}")
            if args.speed > 0:
                time.sleep(1.0 / args.speed)
    except KeyboardInterrupt:
        print("Kullanıcı durdurdu.")

    remaining = producer.flush(15)
    elapsed = time.time() - started
    print(f"Bitti: gönderilen={stats['sent']} hatalı={stats['failed']} "
          f"flush_kalan={remaining} süre={elapsed:.1f}sn")
    return 1 if stats["failed"] or remaining else 0


if __name__ == "__main__":
    sys.exit(main())
