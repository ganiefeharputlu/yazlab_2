# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO, Apache Kafka, Spark Structured Streaming, ClickHouse, Grafana ve Docker Compose
kullanarak eşik tabanlı adaptif trafik sinyal kontrolü prototipi.

## Mimari

SUMO (TraCI) → Kafka producer → Kafka → Spark Streaming → ClickHouse → Grafana
                    ↑                                  ↓
                    └──────── Karar servisi ◄──────────┘

## Çalıştırma

Gereksinimler: Docker Desktop (açık ve çalışır durumda), Git, Python 3.12.

```bash
git clone https://github.com/ganiefeharputlu/yazlab_2.git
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

SUMO ve karar servisi eklendikçe bu bölüm güncellenecektir.
Gerçek producer hazır olana kadar test verisi için [tools/fake_producer](tools/fake_producer/README.md) kullanılabilir.
Deney sonuçlarının tablo ve grafikleri için: [analysis/README.md](analysis/README.md).

## Kullanılan Araçlar

SUMO, OpenStreetMap, Python + TraCI, Apache Kafka, Spark Structured Streaming,
ClickHouse, Grafana, Docker Compose, Git.
