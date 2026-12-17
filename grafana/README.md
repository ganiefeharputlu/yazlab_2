# Grafana dashboard

`docker compose up -d` sonrası `http://localhost:3000` adresinde **Trafik Kontrol → Trafik Sinyal Kontrol - Genel Bakış**
panosu hazır gelir. Elle bir şey kurmak gerekmez; veri kaynağı ve pano dosyalardan yüklenir.

## Dosyalar

| Dosya | Görevi |
|---|---|
| `provisioning/datasources/clickhouse.yml` | ClickHouse veri kaynağı (bağlantı bilgileri `.env` değişkenlerinden) |
| `provisioning/dashboards/dashboards.yml` | `dashboards/` klasöründeki panoları otomatik yükler |
| `dashboards/traffic-overview.json` | Pano tanımı (13 panel) |

## Panolar

Üst kısımdaki **Koşu (run_id)** listesi hangi deneyin gösterileceğini seçer (en yeni koşu en üstte).
Pano 5 saniyede bir kendini yeniler; zaman aralığı varsayılan olarak son 15 dakikadır.

| Panel | İçerik | Kaynak tablo |
|---|---|---|
| K1 / K2 / K3 anlık kuyruk | Son pencerede şerit başına ortalama kuyruk; renk yalnızca görsel (yeşil <3, turuncu 3-6, kırmızı ≥6) | `traffic_metrics` |
| Seçili sinyal planı | Her kavşakta şu an uygulanan plan | `signal_decisions` |
| Kuyruk, bekleme, hız, doluluk | Kavşak başına zaman serileri | `traffic_metrics` |
| Kontrol değişiklikleri zaman çizelgesi | Her kavşakta devrede olan planın zamana göre değişimi | `traffic_metrics` + `signal_decisions` |
| Uçtan uca gecikme | Üretimden kararın uygulanmasına geçen ortalama süre | `latency_log` |
| Spark işleme gecikmesi | Pencerenin son verisi ile özetin yazılması arasındaki süre | `traffic_metrics` |
| İşlenen kayıt / saniye | Spark'ın veri akış hızı | `pipeline_stats` |
| Karar günlüğü | Son 20 plan değişikliği ve sebebi | `signal_decisions` |

Kuyruk renk eşikleri yalnızca görseldir; plan değişikliğini tetikleyen asıl eşikler karar servisindedir.
Analiz (Spark) ve kontrol (karar servisi) ayrı tutulmuştur.

## Pano nasıl değiştirilir?

Arayüzde yapılan değişiklikler Grafana yeniden başlayınca kaybolur. Kalıcı olması için değişikliği
`dashboards/traffic-overview.json` dosyasına yazın (arayüzde *Export → JSON* ile alınabilir), ardından:

```powershell
docker compose restart grafana
```

Windows'ta Docker dosya değişikliğini bildirmediği için Grafana'nın yeni JSON'u görmesi yeniden başlatma gerektirir.

## Sahte veriyle deneme

```powershell
cd tools/fake_producer
.venv/Scripts/python fake_producer.py --run-id demo --scenario yogun --duration 360 --speed 3
```

Yaklaşık 2 dakika sonra pano dolmaya başlar. `signal_decisions` ve `latency_log` tablolarını karar servisi doldurur;
o gelene kadar "Seçili sinyal planı" ve gecikme panelleri başlangıç/boş durumda görünür.
Deneme bitince verileri temizlemek için proje kök klasöründe:

```powershell
powershell -File tools/clear_data.ps1
```
