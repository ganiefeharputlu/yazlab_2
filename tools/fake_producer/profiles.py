"""Sahte üretici için kavşak, şerit ve senaryo tanımları.

Buradaki sayılar gerçek SUMO verisi değil; sadece hattı (Kafka -> Spark ->
ClickHouse -> Grafana) gerçek veri gelmeden test edebilmek için kullanılır.
"""

INTERSECTIONS = ["K1", "K2", "K3"]
APPROACHES = ["N", "S", "E", "W"]          # kavşağa giriş yönleri
NS_APPROACHES = {"N", "S"}                 # kuzey-güney grubu; diğerleri doğu-batı

# Tek şeridin kabaca fiziksel özellikleri
FREE_FLOW_SPEED = 13.9      # m/sn (~50 km/sa), akıcı trafikte hız
SERVICE_RATE = 0.5          # yeşilde saniyede geçebilen araç (~1800 araç/saat)
LANE_CAPACITY_VEHICLES = 25 # doluluk hesabı için şeride sığan araç sayısı
CYCLE_SECONDS = 60          # sabit sinyal döngüsü: 30 sn KG yeşil, 30 sn DB yeşil

# Normal talep: şerit başına saniyede gelen ortalama araç (~430 araç/saat)
BASE_ARRIVAL_RATE = 0.12

SCENARIOS = {
    # Dengeli, akıcı trafik (temel referans)
    "normal": {},
    # Orta bölümde kuzey-güney yönünde ani talep artışı (zirve saat etkisi)
    "yogun": {"ns_demand_multiplier": 2.4, "window": (0.30, 0.70)},
    # Orta bölümde K2'nin doğu girişinde kapasite düşüşü (şerit kapanması)
    "kapasite_azalmasi": {
        "capacity_multiplier": 0.35,
        "affected": ("K2", "E"),
        "window": (0.30, 0.70),
    },
}


def lane_id(intersection: str, approach: str) -> str:
    """Örn. K1_N_0 : K1 kavşağı, kuzey girişi, 0 numaralı şerit."""
    return f"{intersection}_{approach}_0"
