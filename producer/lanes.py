"""Kavşaklara gelen SUMO şeritlerini okunabilir adlara çevirir: K2_W_0 gibi.

Yön, aracın kavşağa GELDİĞİ taraftır: batıdan gelip doğuya giden şerit W olur.
"""

import json

import traci


def approach_of(lane_id: str) -> str:
    """Şeridin son parçasının yönüne bakarak aracın hangi taraftan geldiğini bulur."""
    shape = traci.lane.getShape(lane_id)
    (x1, y1), (x2, y2) = shape[-2], shape[-1]
    dx, dy = x2 - x1, y2 - y1
    if abs(dx) >= abs(dy):
        return "W" if dx > 0 else "E"   # doğuya gidiyorsa batıdan gelmiştir
    return "S" if dy > 0 else "N"       # kuzeye gidiyorsa güneyden gelmiştir


def load_intersections(path) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def build_lane_map(intersections: dict) -> dict:
    """{K1: [(sumo_lane, "K1_W_0"), ...], ...} biçiminde şerit listesi döndürür."""
    lane_map = {}
    for name, info in intersections.items():
        lanes = sorted(set(traci.trafficlight.getControlledLanes(info["tls_id"])))
        counters = {}
        entries = []
        for lane in lanes:
            direction = approach_of(lane)
            index = counters.get(direction, 0)
            counters[direction] = index + 1
            entries.append((lane, f"{name}_{direction}_{index}"))
        lane_map[name] = entries
    return lane_map
