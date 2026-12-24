# SUMO producer

SUMO'yu TraCI ile çalıştırır ve K1-K3 kavşaklarına gelen her şeridin verisini her simülasyon
saniyesinde `traffic.raw` topic'ine gönderir. Kavşaklar `sumo/intersections.json` dosyasından okunur.

## Docker ile (önerilen)

`docker compose up -d` producer'ı da başlatır: varsayılan olarak `yogun` senaryosunu adaptif modda bir kez
koşturur ve kapanır. Spark'ın hazırlanması için önce 60 sn bekler. Log: `docker logs -f producer`.
Koşu özeti `results/compose/runs.csv` dosyasına yazılır (deney sonuçları `results/runs.csv` ile karışmaz).

Başka bir koşu için:

```powershell
docker compose run --rm -e SCENARIO=normal -e CONTROL_MODE=fixed -e SEED=2 producer
```

İmajda SUMO 1.29.0, pip paketi (`eclipse-sumo`) olarak kuruludur; ayrıca SUMO kurmak gerekmez.

## Yerelde kurulum (bir kez, repo kökünde)

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r producer/requirements.txt
```

SUMO 1.29.0 kurulu ve `SUMO_HOME` tanımlı olmalı.

## Çalıştırma

Önce sistem ayakta olmalı (`docker compose up -d`). Sonra repo kökünde:

```powershell
$env:SCENARIO="yogun"; $env:SEED="1"; python producer/producer.py
```

Kafka olmadan denemek için (kayıtları ekrana yazar):

```powershell
$env:DRY_RUN="1"; $env:SPEED="0"; python producer/producer.py
```

| Ortam değişkeni | Anlamı | Varsayılan |
|---|---|---|
| `SCENARIO` | `normal`, `yogun`, `kapasite_azalmasi` (`sumo/<senaryo>.sumocfg` çalışır) | `normal` |
| `CONTROL_MODE` | `fixed` / `adaptive` | `fixed` |
| `SEED` | Rastgelelik tohumu | `1` |
| `RUN_ID` | Koşu adı; boşsa senaryo, mod, seed ve saatten üretilir | otomatik |
| `SPEED` | Gerçek 1 saniyede kaç simülasyon saniyesi geçeceği. `0` = beklemeden | `5` |
| `DURATION_S` | Simülasyon süresi (sn) | `3600` |
| `SUMO_BINARY` | `sumo` ya da arayüzlü `sumo-gui` | `sumo` |
| `KAFKA_BOOTSTRAP` | Kafka adresi | `localhost:9094` |
| `TOPIC_RAW` | Hedef topic | `traffic.raw` |
| `DRY_RUN` | `1` ise Kafka'ya göndermez | `0` |
| `START_DELAY_S` | Başlamadan önce bekleme (sn); Docker'da 120 | `0` |

`SPEED` neden var: Spark pencereleri gerçek saate (`event_time`) göre açar. Simülasyon beklemeden
koşarsa bir saatlik trafik birkaç saniyede biter ve hepsi tek pencereye düşer. `SPEED=5` ile
20 saniyelik bir Spark penceresi 100 simülasyon saniyesini kapsar (90 sn'lik sinyal döngüsünden uzun),
bir saatlik koşu 12 dakika sürer.

## Adaptif mod

`CONTROL_MODE=adaptive` ile producer ayrıca `signal.decisions` topic'ini dinler. Karar servisinin
verdiği plan değişikliğini (`sabit` ↔ `ana_yol`) bir sonraki simülasyon adımında SUMO'da uygular ve
ClickHouse'a `signal_decisions` ile `latency_log` satırlarını yazar. Her koşu `sabit` planla başlar.

```powershell
# 1. terminal
cd controller; python service.py
# 2. terminal
$env:SCENARIO="yogun"; $env:CONTROL_MODE="adaptive"; python producer/producer.py
```

## Gönderilen mesaj

Her şerit için bir kayıt; şerit adı `<kavşak>_<geldiği yön>_<şerit no>` biçimindedir
(`K2_W_0`: K2'ye batıdan gelen sağ şerit).

```json
{"run_id": "yogun-fixed-s1-20261220221337", "scenario": "yogun", "mode": "fixed", "seed": 1,
 "sim_time": 600, "event_time": 1797794020912,
 "intersection_id": "K2", "lane_id": "K2_W_0", "sumo_lane": "193786250#4_0",
 "halting_count": 3, "vehicle_count": 4, "mean_speed": 1.2,
 "waiting_time": 28.0, "occupancy": 0.131, "current_program": "0"}
```

| Alan | Anlamı |
|---|---|
| `halting_count` | Şeritte duran araç sayısı (kuyruk) |
| `vehicle_count` | Şeritteki araç sayısı |
| `mean_speed` | Ortalama hız (m/s). Şerit boşsa `null`: SUMO boş şeritte hız sınırını verir, ortalamayı bozmasın diye gönderilmez |
| `waiting_time` | Şeritteki araçların toplam bekleme süresi (sn) |
| `occupancy` | Şeridin araçlarla dolu kısmının oranı (0-1) |
| `current_program` | Kavşakta o an çalışan sinyal planı |
| `sumo_lane` | SUMO'daki asıl şerit adı (hata ayıklama için) |
