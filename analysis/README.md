# Sonuç analizi

Deney sonuçlarından rapor için tablo ve grafik üretir. İki parçası var:

| Betik | Girdi | Çıktı |
|---|---|---|
| `run_analysis.py` | `runs.csv` (18 koşunun sonuçları) | Senaryo/mod özet tabloları, % iyileşme, grafikler |
| `pipeline_report.py` | ClickHouse (çalışan sistem) | Koşu bazında Spark gecikmesi, uçtan uca gecikme, kayıt/sn |

## Kurulum (bir kez)

```powershell
cd analysis
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

## 1) Deney sonuçlarının analizi

```powershell
.venv\Scripts\python run_analysis.py --input C:\yol\runs.csv
```

Çıktılar `analysis/output/` klasörüne yazılır:

- `summary.md`: rapora kopyalanabilir tablolar (ortalama ± std, % iyileşme)
- `summary.csv`: aynı sayılar, ham hâliyle
- `fig_all_metrics.png`: 6 gösterge, senaryo × mod (çubuk = ortalama, çizgi = std, nokta = tek seed)
- `fig_improvement.png`: adaptif kontrolün sabit süreliye göre yüzde iyileşmesi
- `fig_<gösterge>.png`: her gösterge için ayrı grafik

### `runs.csv` biçimi

Her satır bir koşudur. Sütun adları `metrics.py` içinde tanımlıdır; farklı adlar gelirse yalnızca o dosya değişir.

| Sütun | Anlamı | Örnek |
|---|---|---|
| `scenario` | `normal`, `yogun`, `kapasite_azalmasi` | `yogun` |
| `mode` | `fixed` / `adaptive` (`sabit` / `adaptif` da kabul edilir) | `adaptive` |
| `seed` | rastgelelik tohumu | `1` |
| `avg_wait` | ortalama bekleme süresi (s) | `47.5` |
| `avg_queue` | ortalama kuyruk uzunluğu (araç) | `8.5` |
| `avg_travel_time` | ortalama seyahat süresi (s) | `144.0` |
| `throughput` | geçen araç sayısı (araç/saat) | `2498` |
| `avg_speed` | ortalama hız (m/s) | `5.6` |
| `stops` | araç başına durma sayısı | `2.2` |

**Yüzde iyileşme:** adaptif kontrolün sabit süreliye göre farkıdır; pozitif değer her zaman "daha iyi" demektir.
Düşük olması iyi olan göstergelerde (bekleme, kuyruk, seyahat süresi, durma) `(sabit − adaptif) / sabit × 100`,
yüksek olması iyi olanlarda (geçen araç, hız) `(adaptif − sabit) / sabit × 100` kullanılır.
Tablodaki ± değeri, aynı seed altında eşleştirilmiş karşılaştırmaların standart sapmasıdır.

## 2) Veri hattı gecikme ve hız raporu

Sistem çalışırken ya da deneyler bittikten sonra (ClickHouse verisi silinmeden önce):

```powershell
.venv\Scripts\python pipeline_report.py
```

`output/pipeline.md` ve `output/pipeline.csv` üretilir. Bağlantı bilgileri `.env.example`, `.env` ve ortam
değişkenlerinden okunur (docker compose ile aynı varsayılanlar).

**Geç kapanan pencereler:** Spark bir zaman penceresini ancak daha yeni veri geldiğinde kapatır. Bu yüzden bir
koşunun son penceresi, bir sonraki koşu başlayana kadar açık kalıp çok geç yazılabilir. Bu pencereler gecikme
hesabını bozmasın diye ayrı sayılır (koşunun son verisinden 30 sn sonra yazılanlar; `--late-cutoff` ile değişir).

## Sahte veriyle deneme

Gerçek sonuçlar gelmeden betiği denemek için:

```powershell
.venv\Scripts\python make_fake_runs.py
.venv\Scripts\python run_analysis.py --input output_fake\runs_FAKE.csv
```

Sahte dosyada `fake=1` sütunu vardır. Analiz betiği bunu görünce tüm grafiklere **"SAHTE VERİ – TEST"** filigranı
ve tablolara uyarı ekler, çıktıyı `output_fake/` klasörüne yazar. Bu klasör git'e girmez; **sahte çıktılar rapora konmaz.**
