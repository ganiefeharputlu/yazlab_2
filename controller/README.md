# Karar servisi

`traffic.metrics` topic'inden Spark'ın kavşak bazlı pencere özetlerini okur, eşik kurallarını uygular ve
plan değişikliği gerekiyorsa `signal.decisions` topic'ine yazar. Kararı SUMO'da producer uygular
(SUMO'ya TraCI ile tek program bağlandığı için). Spark yalnızca analiz yapar, karar vermez.

Sadece `mode=adaptive` koşularına karar verir; sabit zamanlı koşulara dokunmaz.

## Çalıştırma

`docker compose up -d` ile `controller` konteyneri olarak kendiliğinden başlar (log: `docker logs -f controller`).
Yerelde çalıştırmak için:

```powershell
pip install -r controller/requirements.txt
cd controller
python service.py
```

## Karar mantığı (`rules.py`)

Her pencere için kavşağın yoğunluk seviyesi:

| Seviye | Koşul |
|---|---|
| yüksek | en uzun şerit kuyruğu ≥ 8 araç **veya** şerit başına ortalama bekleme ≥ 40 sn |
| düşük | en uzun şerit kuyruğu ≤ 5 araç **ve** ortalama bekleme ≤ 20 sn |
| orta | diğer durumlar |

- **2** ardışık yüksek pencere → `ana_yol` planı (ana yola ~60 sn, yan yola ~22 sn yeşil)
- **10** ardışık düşük pencere → `sabit` plan (eşit yeşil)
- Plan değiştikten sonra en az **6** pencere yeni karar verilmez

Geçiş ve dönüş eşiklerinin farklı olması (hysteresis) ve bekleme süresi, ışığın sürekli plan
değiştirip durmasını önler. Planlar `sumo/tls_plans.add.xml` içindedir; döngü her planda 90 sn'dir.

Tüm değerler ortam değişkeniyle değiştirilebilir: `HIGH_QUEUE`, `HIGH_WAIT`, `LOW_QUEUE`, `LOW_WAIT`,
`HIGH_WINDOWS`, `LOW_WINDOWS`, `MIN_HOLD_WINDOWS`, `FIXED_PROGRAM`, `PRIORITY_PROGRAM`.

### Eşikler nasıl seçildi

Sabit planla koşturulan normal, yoğun ve kapasite azalması senaryolarında (3 seed) pencere bazlı
kuyruk ve bekleme dağılımlarına bakıldı. Normal senaryoda en uzun kuyruk %90 oranında 6 aracın,
bekleme 35 sn'nin altında kalırken yoğunluk dönemlerinde K2'de kuyruk 8-12 araca, K1'de bekleme
44 sn ve üstüne çıkıyor. Eşikler bu iki durumu ayıracak şekilde seçildi.

### Pencere uzunluğu

Spark penceresi en az bir sinyal döngüsünü (90 sn) kapsamalı. Daha kısa pencere döngünün bazen
kırmızı, bazen yeşil kısmına denk gelir ve bekleme değeri pencereden pencereye zıplar; "ardışık yüksek
pencere" şartı hiç oluşmaz. Producer `SPEED=5` ile çalışırken Spark için
`WINDOW_DURATION=20 seconds`, `SLIDE_DURATION=10 seconds` kullanılır: her pencere 100 simülasyon
saniyesini kapsar ve 10 saniyede bir güncellenir.

## Kafka'ya yazılan karar

```json
{"run_id": "yogun-adaptive-s1-...", "scenario": "yogun", "mode": "adaptive",
 "intersection_id": "K2", "level": "yuksek", "from_program": "sabit", "to_program": "ana_yol",
 "reason": "2 pencere yuksek (kuyruk=9, bekleme=24.2 sn)",
 "decided_at_ms": 1797800000000, "last_event_time_ms": 1797799984000, "processed_at_ms": 1797799999700}
```

Producer kararı uyguladığında ClickHouse'a `signal_decisions` (karar günlüğü) ve `latency_log`
(veri üretiminden kararın uygulanmasına kadar geçen süre) satırlarını yazar.
