# Spark Structured Streaming işi

`traffic.raw` topic'ini okur, her kavşak için kısa zaman pencerelerinde trafik göstergeleri hesaplar
ve sonucu **ClickHouse** (`traffic.traffic_metrics`) ile **Kafka** (`traffic.metrics`) içine yazar.
Kontrol kararı burada verilmez; yoğunluk seviyesi ve plan seçimi ayrı karar servisinin işidir.

## Dosyalar

| Dosya | Görevi |
|---|---|
| `job.py` | Ana akış: Kafka oku → özetle → yaz |
| `transform.py` | JSON çözme ve pencere göstergeleri (saf Spark, Kafka'dan bağımsız) |
| `sinks.py` | ClickHouse + Kafka yazıcıları, saniyede işlenen kayıt istatistiği |
| `config.py` | Tüm ayarlar (ortam değişkeninden okunur) |
| `Dockerfile` | Resmi Spark imajı + `clickhouse-connect` |

## Hesaplanan göstergeler

Pencere: varsayılan 20 sn uzunluk, 10 sn kayma (`WINDOW_DURATION`, `SLIDE_DURATION`), bekleme payı 5 sn
(`WATERMARK`). Producer `SPEED=5` ile çalıştığında 20 sn gerçek zaman 100 simülasyon saniyesine denk gelir ve
90 sn'lik sinyal döngüsünün tamamını kapsar. 10 sn'lik pencere (50 sim-sn) döngünün yarısını görür, K1 eşiği hiç aşılmaz.
Gruplama: `run_id, scenario, mode, seed, intersection_id`. Değerler kavşağın şeritleri ve penceredeki
saniyeler üzerinden **ortalamadır**.

| Sütun | Anlamı |
|---|---|
| `queue_length` | Şerit başına ortalama kuyruk (duran araç) |
| `max_queue_length` | Penceredeki en uzun tek şerit kuyruğu |
| `avg_wait_time` | Şerit başına ortalama bekleme (sn) |
| `avg_speed` | Ortalama hız (m/sn) |
| `occupancy` | Ortalama doluluk (0-1) |
| `avg_vehicle_count` | Şerit başına ortalama araç |
| `record_count` | Pencerede işlenen ham kayıt |
| `last_event_time` | Penceredeki en son verinin üretilme anı (gecikme ölçümü için) |

## Bilinen davranışlar

- **Çıktı modu `append`:** Bir pencere, watermark onu geçince **bir kez** yazılır (tekrar satır olmaz).
  Bu yüzden bir koşunun **son ~15 saniyelik penceresi**, arkasından yeni veri gelmedikçe yazılmaz.
- **Gecikme:** Veri üretiminden özetin yazılmasına kadar ölçülen süre ≈ 15 sn (pencere + watermark +
  mikro-grup aralığı). Daha hızlı karar için `WINDOW_DURATION`, `WATERMARK` ve `TRIGGER_INTERVAL` küçültülebilir.
- **Zaman:** Pencereler `event_time` (producer'ın gerçek saati) üzerinden kurulur, simülasyon saati değil.
- **Kontrol noktası** konteyner içindedir; konteyner silinip yeniden yaratılırsa sıfırlanır.
  Kafka'nın verisi de kalıcı değildir, ikisi birlikte sıfırlanır.
- Spark ayrı bir küme olarak değil, tek konteynerde `local[2]` olarak çalışır.

## Çalıştırma

```bash
docker compose up -d spark        # kafka ve clickhouse'u da başlatır
docker logs -f spark              # "[batch N] ... pencere özeti yazıldı" satırlarını görmelisin
```

Test için sahte veri: [tools/fake_producer](../tools/fake_producer/README.md).
