"""Deney sonuç dosyasının (runs.csv) sütun tanımları.

Her satır bir koşudur: bir senaryo + bir kontrol modu + bir seed.
Arkadaşın dosyasındaki sütun adları farklıysa yalnızca bu dosya değiştirilir.
"""

# Koşuyu tanımlayan sütunlar
KEY_COLUMNS = ["scenario", "mode", "seed"]

# Mod adları: CSV'de hangisi yazılmışsa standart ada çevrilir
MODE_ALIASES = {
    "fixed": "fixed", "sabit": "fixed", "fixed_time": "fixed",
    "adaptive": "adaptive", "adaptif": "adaptive",
}
MODE_LABELS = {"fixed": "Sabit süreli", "adaptive": "Adaptif"}
MODE_ORDER = ["fixed", "adaptive"]

SCENARIO_LABELS = {
    "normal": "Normal",
    "yogun": "Talep artışı",
    "kapasite_azalmasi": "Kapasite azalması",
}
SCENARIO_ORDER = ["normal", "yogun", "kapasite_azalmasi"]

# Gösterge: sütun adı, Türkçe etiket, birim, hangi yön daha iyi
METRICS = [
    {"col": "avg_wait",        "label": "Ortalama bekleme süresi", "unit": "s",     "better": "lower"},
    {"col": "avg_queue",       "label": "Ortalama kuyruk uzunluğu", "unit": "araç", "better": "lower"},
    {"col": "avg_travel_time", "label": "Ortalama seyahat süresi", "unit": "s",     "better": "lower"},
    {"col": "throughput",      "label": "Geçen araç sayısı",       "unit": "araç/saat", "better": "higher"},
    {"col": "avg_speed",       "label": "Ortalama hız",            "unit": "m/s",   "better": "higher"},
    {"col": "stops",           "label": "Araç başına durma",       "unit": "adet",  "better": "lower"},
]

REQUIRED_COLUMNS = KEY_COLUMNS + [m["col"] for m in METRICS]

# Sahte veriyle üretilen dosyalarda bulunan işaret sütunu
FAKE_FLAG_COLUMN = "fake"
