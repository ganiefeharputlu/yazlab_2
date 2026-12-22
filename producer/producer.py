"""SUMO'yu TraCI ile çalıştırır ve K1-K3 şeritlerinin verisini her simülasyon saniyesinde
traffic.raw topic'ine gönderir.

Çalıştırma (repo kökünde):
    python producer/producer.py
Ayarlar ortam değişkenleriyle verilir, bkz. config.py ve producer/README.md
"""

import json
import time

import traci

import config
from lanes import build_lane_map, load_intersections
from summary import append_csv, build_summary, insert_clickhouse


def make_kafka_producer():
    if not config.KAFKA_ENABLED:
        return None
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "linger.ms": 50})


def lane_record(intersection, tls_id, sumo_lane, lane_name, sim_time, now_ms):
    vehicles = traci.lane.getLastStepVehicleNumber(sumo_lane)
    return {
        "run_id": config.RUN_ID,
        "scenario": config.SCENARIO,
        "mode": config.CONTROL_MODE,
        "seed": config.SEED,
        "sim_time": int(sim_time),
        "event_time": now_ms,
        "intersection_id": intersection,
        "lane_id": lane_name,
        "sumo_lane": sumo_lane,
        "halting_count": traci.lane.getLastStepHaltingNumber(sumo_lane),
        "vehicle_count": vehicles,
        # Şerit boşken SUMO hız sınırını döndürür; ortalamayı bozmasın diye boş şeritte hız gönderilmez
        "mean_speed": round(traci.lane.getLastStepMeanSpeed(sumo_lane), 2) if vehicles else None,
        "waiting_time": round(traci.lane.getWaitingTime(sumo_lane), 1),
        "occupancy": round(traci.lane.getLastStepOccupancy(sumo_lane), 3),
        "current_program": traci.trafficlight.getProgram(tls_id),
    }


def main():
    if config.START_DELAY_S > 0:
        # Docker'da Spark'ın akışı başlatmasını bekle; yoksa ilk kayıtlar işlenmeden kalır
        print(f"{config.START_DELAY_S} sn bekleniyor (Spark hazırlanıyor)...", flush=True)
        time.sleep(config.START_DELAY_S)
    intersections = load_intersections(config.INTERSECTIONS_FILE)
    raw_dir = config.RESULTS_DIR / "raw" / config.RUN_ID
    raw_dir.mkdir(parents=True, exist_ok=True)
    tripinfo = raw_dir / "tripinfo.xml"
    traci.start([config.SUMO_BINARY, "-c", str(config.SUMO_CFG),
                 "--seed", str(config.SEED), "--no-step-log", "--no-warnings",
                 "--tripinfo-output", str(tripinfo)])
    lane_map = build_lane_map(intersections)
    kafka = make_kafka_producer()

    # Her koşu sabit planla başlar; adaptif modda planı karar servisi değiştirir
    for info in intersections.values():
        traci.trafficlight.setProgram(info["tls_id"], config.FIXED_PROGRAM)
    applier = None
    if config.CONTROL_MODE == "adaptive" and kafka is not None:
        from decisions import DecisionApplier
        applier = DecisionApplier(intersections)

    print(f"run_id={config.RUN_ID} | senaryo={config.SCENARIO} | mod={config.CONTROL_MODE} | "
          f"seed={config.SEED} | hiz={config.SPEED}x | kafka={'YOK (deneme)' if kafka is None else config.KAFKA_BOOTSTRAP}")
    for name, lanes in lane_map.items():
        print(f"  {name}: {', '.join(n for _, n in lanes)}")

    sent = 0
    halting_total = 0          # koşu sonu ortalama kuyruk için
    wall_start = time.time()
    try:
        while traci.simulation.getTime() < config.DURATION_S:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            now_ms = int(time.time() * 1000)

            for name, lanes in lane_map.items():
                tls_id = intersections[name]["tls_id"]
                for sumo_lane, lane_name in lanes:
                    record = lane_record(name, tls_id, sumo_lane, lane_name, sim_time, now_ms)
                    halting_total += record["halting_count"]
                    if kafka is not None:
                        kafka.produce(config.TOPIC_RAW, key=name, value=json.dumps(record))
                    elif config.DRY_RUN and sim_time % 300 == 0:
                        print(json.dumps(record, ensure_ascii=False))
                    sent += 1
            if kafka is not None:
                kafka.poll(0)
            if applier is not None:
                applier.poll_and_apply(sim_time)

            if sim_time % 300 == 0:
                print(f"t={sim_time:.0f} sn | gonderilen kayit={sent}", flush=True)

            # İstenen hızda ilerle: SPEED=5 ise gerçek 1 saniyede 5 simülasyon saniyesi
            if config.SPEED > 0:
                wait = wall_start + sim_time / config.SPEED - time.time()
                if wait > 0:
                    time.sleep(wait)
    finally:
        if kafka is not None:
            kafka.flush(10)
        if applier is not None:
            applier.close()
        traci.close()
    applied = f", {applier.applied} karar uygulandi" if applier is not None else ""
    print(f"Bitti: {sent} kayit{applied}, {time.time() - wall_start:.0f} sn surdu.")

    # Koşu sonu özeti (sadece simülasyon tam süre koştuysa)
    if traci_finished(sent, lane_map):
        row = build_summary(tripinfo, halting_total / max(sent, 1))
        append_csv(row, config.RESULTS_DIR / "runs.csv")
        if config.SUMMARY_TO_CLICKHOUSE and not config.DRY_RUN:
            insert_clickhouse(row)
        print("Ozet:", row, flush=True)


def traci_finished(sent, lane_map):
    lanes_per_step = sum(len(v) for v in lane_map.values())
    return sent >= lanes_per_step * config.DURATION_S


if __name__ == "__main__":
    main()
