# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO, Apache Kafka, Spark Structured Streaming, ClickHouse, Grafana ve Docker Compose
kullanarak eşik tabanlı adaptif trafik sinyal kontrolü prototipi.

## Mimari

SUMO (TraCI) → Kafka producer → Kafka → Spark Streaming → ClickHouse → Grafana
                    ↑                                  ↓
                    └──────── Karar servisi ◄──────────┘

## Çalıştırma

Gereksinimler: Docker Desktop (açık ve çalışır durumda) ve Git. Sistemi çalıştırmak için başka bir kurulum
gerekmez; SUMO dahil her şey Docker imajlarının içindedir. Python 3.12 yalnızca analiz betikleri ve 18 koşuluk
deney betiği için gerekir.

```bash
git clone <repo-adresi> yazlab_2
cd yazlab_2
cp .env.example .env      # isteğe bağlı: varsayılanlar zaten compose dosyasında var
docker compose up -d
```

İlk çalıştırmada Docker imajları ve Grafana'nın ClickHouse eklentisi indirilir (internet gerekir).
Durdurmak için `docker compose down`; verilerle birlikte sıfırlamak için `docker compose down -v`.

| Servis | Adres | Not |
|---|---|---|
| Kafka (bilgisayardan) | `localhost:9094` | Konteynerler arası: `kafka:9092` |
| ClickHouse (HTTP) | `http://localhost:8123` | Veritabanı `traffic`; tablolar `clickhouse/init.sql` |
| Grafana | `http://localhost:3000` | Geliştirme ortamı girişi `.env.example` içinde; ayrıntı [grafana/README.md](grafana/README.md) |
| Spark | (adres yok) | Log: `docker logs -f spark`; ayrıntı [spark/README.md](spark/README.md) |
| Karar servisi | (adres yok) | Log: `docker logs -f controller`; ayrıntı [controller/README.md](controller/README.md) |
| Producer (SUMO) | (adres yok) | Log: `docker logs -f producer`; ayrıntı [producer/README.md](producer/README.md) |

`docker compose up -d` tüm sistemi başlatır ve tanıtım için bir simülasyon koşusu yapar: `yogun` senaryosu,
adaptif kontrol, 5 kat hız. Producer Spark'ın hazırlanması için 2 dakika bekler, koşu ise 12 dakika
sürer (toplam yaklaşık 14 dakika). Kararlar Grafana'da ve `docker logs -f producer` çıktısında görülür.
Başka bir senaryo ya da mod için:

```bash
docker compose run --rm -e SCENARIO=kapasite_azalmasi -e CONTROL_MODE=adaptive producer
```

Senaryolar: `normal`, `yogun` (talep artışı), `kapasite_azalmasi` (şerit kapanması). Modlar: `fixed`, `adaptive`.
18 koşuluk deneyin tamamı için: `python experiments/run_all.py` (yerel Python ve SUMO ile).
Deney sonuçlarının tablo ve grafikleri için: [analysis/README.md](analysis/README.md).

## Kullanılan Araçlar

SUMO, OpenStreetMap, Python + TraCI, Apache Kafka, Spark Structured Streaming,
ClickHouse, Grafana, Docker Compose, Git.
