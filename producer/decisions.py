"""signal.decisions topic'inden karar servisinin kararlarını okur ve SUMO'da uygular.

Uygulanan her kararı ClickHouse'a yazar:
  - signal_decisions: hangi kavşakta, ne zaman, hangi plandan hangisine, neden
  - latency_log: verinin üretilmesinden kararın SUMO'da uygulanmasına kadar geçen süre
"""

import json
import time
from datetime import datetime, timezone

import traci
from confluent_kafka import OFFSET_END, Consumer, TopicPartition

import config


def _dt(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc) if ms else None


class DecisionApplier:
    def __init__(self, intersections):
        self.intersections = intersections
        self.consumer = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": f"producer-{config.RUN_ID}",
            "enable.auto.commit": False,
        })
        # Sadece bu koşu başladıktan sonra gelen kararlar okunur
        self.consumer.assign([TopicPartition(config.TOPIC_DECISIONS, 0, OFFSET_END)])
        self.clickhouse = self._clickhouse()
        self.applied = 0

    @staticmethod
    def _clickhouse():
        try:
            import clickhouse_connect
            return clickhouse_connect.get_client(
                host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT,
                username=config.CLICKHOUSE_USER, password=config.CLICKHOUSE_PASSWORD,
                database=config.CLICKHOUSE_DB)
        except Exception as exc:  # ClickHouse yoksa kararlar yine uygulanır, sadece kaydedilmez
            print(f"[uyari] ClickHouse'a baglanilamadi, kararlar kaydedilmeyecek: {exc}")
            return None

    def poll_and_apply(self, sim_time):
        while True:
            msg = self.consumer.poll(0)
            if msg is None:
                return
            if msg.error():
                print(f"[uyari] {msg.error()}")
                continue
            d = json.loads(msg.value())
            if d.get("run_id") != config.RUN_ID:
                continue
            self._apply(d, sim_time)

    def _apply(self, d, sim_time):
        name = d["intersection_id"]
        traci.trafficlight.setProgram(self.intersections[name]["tls_id"], d["to_program"])
        applied_ms = int(time.time() * 1000)
        self.applied += 1
        e2e = applied_ms - d["last_event_time_ms"] if d.get("last_event_time_ms") else None
        print(f"[karar uygulandi] t={sim_time:.0f} sn {name}: {d['from_program']} -> {d['to_program']} "
              f"| uctan uca gecikme={e2e} ms | {d['reason']}", flush=True)
        if self.clickhouse is None:
            return
        try:
            self.clickhouse.insert(
                "signal_decisions",
                [[_dt(d["decided_at_ms"]), _dt(applied_ms), d["run_id"], d["scenario"], d["mode"],
                  name, d["level"], d["from_program"], d["to_program"], d["reason"]]],
                column_names=["decided_at", "applied_at", "run_id", "scenario", "mode", "intersection_id",
                              "level", "from_program", "to_program", "reason"])
            if e2e is not None:
                self.clickhouse.insert(
                    "latency_log",
                    [[d["run_id"], name, _dt(d["last_event_time_ms"]), _dt(d["processed_at_ms"]),
                      _dt(d["decided_at_ms"]), _dt(applied_ms), max(e2e, 0)]],
                    column_names=["run_id", "intersection_id", "event_time", "spark_time",
                                  "decided_at", "applied_at", "e2e_latency_ms"])
        except Exception as exc:
            print(f"[uyari] karar ClickHouse'a yazilamadi: {exc}")

    def close(self):
        self.consumer.close()
