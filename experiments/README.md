# Deneyler

Sabit zamanlı kontrol ile eşik tabanlı adaptif kontrolü aynı koşullar altında karşılaştırır.

## Deney tasarımı

| | |
|---|---|
| Senaryolar | `normal`, `yogun` (talep artışı), `kapasite_azalmasi` (şerit kapanması); ayrıntı [sumo/README.md](../sumo/README.md) |
| Kontrol | `fixed`: koşu boyunca `sabit` plan · `adaptive`: karar servisi `sabit` ↔ `ana_yol` arasında geçiş yapar |
| Seed | 1, 2, 3 |
| Süre | 3600 simülasyon saniyesi |
| Toplam | 3 senaryo × 2 mod × 3 seed = **18 koşu** |

Karşılaştırmanın adil olması için iki modda da şunlar aynı tutulur:
- Ağ, route dosyası ve simülasyon süresi.
- Seed. Aynı seed, araçların giriş zamanlarını birebir aynı üretir. Yani sabit ve adaptif koşu aynı trafiği görür.
- Başlangıç planı. Her koşu `sabit` planla başlar, adaptif modda yalnızca karar servisi planı değiştirebilir.

Sabit zamanlı koşularda kontrol olmadığı için Kafka/Spark hattı gerekmez. Bu koşular beklemeden (~15 sn) çalışır.
Bu durum sonucu etkilemez, çünkü SUMO'nun ilerleyişi gerçek saatten bağımsızdır. Nitekim karar servisinin
hiç plan değiştirmediği `normal` seed 3 adaptif koşusu, sabit koşuyla birebir aynı sonucu verdi.
Adaptif koşularda tüm hat çalışır ve simülasyon 5 kat hızda ilerler (bir koşu ~12 dk).

## Ölçülen göstergeler

Her koşunun sonunda producer, SUMO'nun `tripinfo` çıktısından bir özet satırı üretir (`producer/summary.py`):

| Sütun | Anlamı |
|---|---|
| `avg_wait` | Araç başına ortalama bekleme süresi (sn) |
| `avg_queue` | K1-K3 şeritlerinde ortalama duran araç sayısı (şerit başına, her saniyenin ortalaması). Boş şeritler de ortalamaya girdiği için küçük çıkar |
| `avg_travel_time` | Araç başına ortalama yolculuk süresi (sn) |
| `throughput` | Koşu boyunca hedefine ulaşan araç sayısı (koşu 1 saat olduğu için araç/saat) |
| `avg_speed` | Araç başına ortalama hız: yol uzunluğu / yolculuk süresi (m/sn) |
| `stops` | Araç başına durma sayısı |

Satır `results/runs.csv` dosyasına ve ClickHouse'daki `run_summary` tablosuna yazılır.
Her koşunun ham SUMO çıktısı `results/raw/<run_id>/` klasöründe tutulur (git'e girmez).

Sistem göstergeleri (uçtan uca gecikme, işlenen kayıt/sn) koşu sırasında ClickHouse'a yazılır
(`latency_log`, `pipeline_stats`). Rapor için [analysis/README.md](../analysis/README.md) içindeki `pipeline_report.py` kullanılır.

## Çalıştırma

Yerel Python ortamı ve SUMO 1.29.0 gerekir ([producer/README.md](../producer/README.md)). Repo kökünde:

```powershell
docker compose up -d
docker compose stop producer      # tanıtım koşusu deneyle aynı anda çalışmasın
.venv\Scripts\python experiments\run_all.py --no-controller
```

`--no-controller`: karar servisi zaten `docker compose` ile çalışıyor. Compose kullanılmıyorsa bu seçenek
verilmez, betik karar servisini kendisi başlatır.

Bir kısmını koşturmak için:

```powershell
.venv\Scripts\python experiments\run_all.py --scenarios yogun --modes adaptive --seeds 1
```

Biten her koşu hemen `results/runs.csv` dosyasına yazılır. Betik yarıda kesilirse tekrar çalıştırıldığında
dosyada olan koşuları atlar, kalanlardan devam eder. Yarıda kalan koşu ise baştan yapılır.

## Sonuçlar

Deneylerin sonuçları `results/runs.csv` dosyasındadır. Tablo ve grafikler şöyle üretilir:

```powershell
cd analysis
.venv\Scripts\python run_analysis.py --input ..\results\runs.csv
```

Çıktılar `analysis/output/` klasörüne yazılır. Adaptif kontrolün sabit zamanlıya göre iyileşmesi (3 seed ortalaması):

| Gösterge | Normal | Talep artışı | Kapasite azalması |
|---|---:|---:|---:|
| Ortalama bekleme süresi | %1.9 | %62.2 | %19.7 |
| Ortalama seyahat süresi | %0.6 | %35.4 | %7.7 |
| Araç başına durma | %1.0 | %51.3 | %17.4 |
| Geçen araç sayısı | %0.0 | %5.1 | %0.1 |
| Ortalama hız | %0.4 | %16.0 | %4.6 |

Ayrıntılı tablo: [analysis/output/summary.md](../analysis/output/summary.md).
