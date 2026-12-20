"""Karar servisi: traffic.metrics'ten Spark'ın pencere özetlerini okur, eşik kurallarını uygular,
plan değişikliği gerekirse signal.decisions topic'ine yazar. Kararı SUMO'ya producer uygular.

Sadece mode="adaptive" koşularına karar verir; sabit zamanlı koşulara dokunmaz.
"""

import json
import time

from confluent_kafka import Consumer, Producer

import config
from rules import Controller


def main():
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": config.GROUP_ID,
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([config.TOPIC_METRICS])
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    controller = Controller(t=config.THRESHOLDS)
    print(f"Karar servisi basladi: {config.TOPIC_METRICS} -> {config.TOPIC_DECISIONS} | {config.THRESHOLDS}", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[uyari] {msg.error()}", flush=True)
                continue
            m = json.loads(msg.value())
            if m.get("mode") != "adaptive":
                continue

            key = (m["run_id"], m["intersection_id"])
            decision = controller.on_window(key, m["max_queue_length"], m["avg_wait_time"] or 0.0)
            if decision is None:
                continue

            out = {
                "run_id": m["run_id"],
                "scenario": m["scenario"],
                "mode": m["mode"],
                "intersection_id": m["intersection_id"],
                "level": decision.level,
                "from_program": decision.from_program,
                "to_program": decision.to_program,
                "reason": decision.reason,
                "decided_at_ms": int(time.time() * 1000),
                # gecikme ölçümü için: verinin üretildiği an ve Spark'ın işlediği an
                "last_event_time_ms": m.get("last_event_time_ms"),
                "processed_at_ms": m.get("processed_at_ms"),
            }
            producer.produce(config.TOPIC_DECISIONS, key=m["intersection_id"], value=json.dumps(out))
            producer.poll(0)
            print(f"[karar] {m['run_id']} {m['intersection_id']}: {decision.from_program} -> "
                  f"{decision.to_program} ({decision.reason})", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(5)
        consumer.close()


if __name__ == "__main__":
    main()
