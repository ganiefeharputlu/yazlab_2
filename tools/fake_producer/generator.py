"""Sahte trafik üretim mantığı (Kafka'dan bağımsız, saf Python).

Her şerit için basit bir kuyruk modeli kullanılır:
  - araçlar rastgele gelir (talep),
  - yeşil yanan grubun şeritlerinde araçlar belli hızla geçer,
  - kırmızıda kuyruk birikir.
Çıktı, taslak veri sözleşmesindeki traffic.raw alanlarına uygundur.
"""

import math
import random
import time

from profiles import (
    APPROACHES,
    BASE_ARRIVAL_RATE,
    CYCLE_SECONDS,
    FREE_FLOW_SPEED,
    INTERSECTIONS,
    LANE_CAPACITY_VEHICLES,
    NS_APPROACHES,
    SCENARIOS,
    SERVICE_RATE,
    lane_id,
)


class FakeTraffic:
    def __init__(self, run_id, scenario, mode, seed, duration_s):
        if scenario not in SCENARIOS:
            raise ValueError(f"Bilinmeyen senaryo: {scenario} (geçerli: {list(SCENARIOS)})")
        self.run_id = run_id
        self.scenario = scenario
        self.mode = mode
        self.seed = seed
        self.duration_s = duration_s
        self.rng = random.Random(seed)       # aynı seed -> aynı veri (tekrarlanabilirlik)
        self.profile = SCENARIOS[scenario]
        # her şeridin kuyruk uzunluğu (araç sayısı)
        self.queues = {(i, a): 0.0 for i in INTERSECTIONS for a in APPROACHES}

    # ---- yardımcılar ----
    def _in_window(self, sim_time):
        start, end = self.profile.get("window", (1.0, 1.0))
        frac = sim_time / self.duration_s
        return start <= frac <= end

    def _arrival_rate(self, intersection, approach, sim_time):
        rate = BASE_ARRIVAL_RATE
        # hafif dalgalanma: talep sabit olmasın
        rate *= 1.0 + 0.15 * math.sin(sim_time / 45.0 + len(intersection))
        mult = self.profile.get("ns_demand_multiplier")
        if mult and self._in_window(sim_time) and approach in NS_APPROACHES:
            rate *= mult
        return rate

    def _service_rate(self, intersection, approach, sim_time):
        # 60 sn'lik döngü: ilk 30 sn kuzey-güney yeşil, sonraki 30 sn doğu-batı yeşil
        phase = sim_time % CYCLE_SECONDS
        ns_green = phase < CYCLE_SECONDS / 2
        green = ns_green if approach in NS_APPROACHES else not ns_green
        rate = SERVICE_RATE if green else 0.0
        affected = self.profile.get("affected")
        if affected and (intersection, approach) == affected and self._in_window(sim_time):
            rate *= self.profile["capacity_multiplier"]
        return rate

    def _poisson_like(self, lam):
        """Küçük lambda için hızlı, yaklaşık Poisson (stdlib'de poisson yok)."""
        return max(0, round(self.rng.gauss(lam, math.sqrt(max(lam, 1e-9)))))

    # ---- ana adım ----
    def step(self, sim_time):
        """Bir saniyelik adım: tüm şeritler için kayıt listesi döndürür."""
        records = []
        now_ms = int(time.time() * 1000)
        for intersection in INTERSECTIONS:
            for approach in APPROACHES:
                key = (intersection, approach)
                lam = self._arrival_rate(intersection, approach, sim_time)
                arrivals = self._poisson_like(lam)
                departures = self._poisson_like(self._service_rate(intersection, approach, sim_time))
                self.queues[key] = max(0.0, self.queues[key] + arrivals - departures)

                halting = int(self.queues[key])
                moving = max(0, round(self.rng.gauss(lam * 10, 1.0)))
                vehicles = halting + moving
                speed = FREE_FLOW_SPEED * (1 - halting / vehicles) * 0.9 if vehicles else FREE_FLOW_SPEED
                speed = max(0.0, speed + self.rng.gauss(0, 0.3))

                records.append({
                    "run_id": self.run_id,
                    "scenario": self.scenario,
                    "mode": self.mode,
                    "seed": self.seed,
                    "sim_time": sim_time,
                    "event_time": now_ms,
                    "intersection_id": intersection,
                    "lane_id": lane_id(intersection, approach),
                    "halting_count": halting,
                    "vehicle_count": vehicles,
                    "mean_speed": round(speed, 2),
                    # bekleyen araçların yaklaşık toplam bekleme süresi (sn)
                    "waiting_time": round(halting * 4.0, 1),
                    "occupancy": round(min(1.0, vehicles / LANE_CAPACITY_VEHICLES), 3),
                    "current_program": "plan_A",
                })
        return records
