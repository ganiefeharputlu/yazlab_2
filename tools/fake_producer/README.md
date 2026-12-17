# Sahte trafik üreticisi

Gerçek SUMO producer hazır olana kadar `traffic.raw` topic'ini besleyen geliştirme aracı.
Spark ve Grafana tarafı bununla geliştirilip test edilir. Üretilen veri **gerçek değildir**.

## Kurulum (bir kez)

```powershell
cd tools/fake_producer
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

## Çalıştırma

Önce Kafka ayakta olmalı (`docker compose up -d` proje kökünde).

```powershell
# 5 dakikalık yoğunluk senaryosu, 10 kat hızlı
.venv\Scripts\python fake_producer.py --scenario yogun --duration 300 --speed 10
```

| Seçenek | Anlamı | Varsayılan |
|---|---|---|
| `--scenario` | `normal`, `yogun`, `kapasite_azalmasi` | `normal` |
| `--mode` | `fixed` veya `adaptive` (sadece etiket) | `fixed` |
| `--seed` | Aynı seed aynı veriyi üretir | `1` |
| `--duration` | Simülasyon süresi (sn) | `600` |
| `--speed` | 1 = gerçek zaman, 10 = 10 kat hızlı, 0 = beklemeden | `1` |
| `--bootstrap` | Kafka adresi (konteyner içinden `kafka:9092`) | `localhost:9094` |
| `--topic` | Hedef topic | `traffic.raw` |

Her seçenek aynı adlı ortam değişkeniyle de verilebilir (`SCENARIO`, `CONTROL_MODE`, `SEED`,
`DURATION_S`, `SPEED`, `KAFKA_BOOTSTRAP`, `TOPIC_RAW`, `RUN_ID`).

## Üretilen mesaj (taslak veri sözleşmesi)

3 kavşak (K1-K3) x 4 yön = 12 şerit, her sim saniyesinde şerit başına 1 JSON kayıt:

```json
{"run_id": "fake-1", "scenario": "yogun", "mode": "fixed", "seed": 1,
 "sim_time": 42, "event_time": 1797513872321,
 "intersection_id": "K2", "lane_id": "K2_N_0",
 "halting_count": 12, "vehicle_count": 15, "mean_speed": 3.1,
 "waiting_time": 48.0, "occupancy": 0.6, "current_program": "plan_A"}
```

`event_time` gerçek saat (ms), `sim_time` simülasyon saniyesidir. Alanlar, gerçek producer'la
veri sözleşmesi netleşince güncellenecektir.
