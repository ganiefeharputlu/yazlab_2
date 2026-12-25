# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

İzmit'te birbirine bağlı üç sinyalize kavşaktan oluşan gerçek bir yol ağı üzerinde trafiği canlı olarak izleyen ve
yoğunluk arttığında sinyal planını eşik kurallarıyla değiştiren bir prototip. Simülasyon SUMO ile yapılır; veri
Kafka üzerinden Spark Structured Streaming'e akar, kavşak göstergeleri ClickHouse'ta saklanıp Grafana'da izlenir,
ayrı bir karar servisi de seçtiği planı TraCI ile simülasyona geri besler. Bütün sistem tek bir Docker Compose
komutuyla başlar.

Ayrıntılı açıklama, deney tasarımı ve sonuçlar için proje raporu: [rapor/rapor.pdf](rapor/rapor.pdf)
(Markdown hâli: [rapor/rapor.md](rapor/rapor.md)).

## Mimari

![Genel mimari](rapor/sekiller/mimari.png)

Producer, SUMO'yu TraCI ile her simülasyon saniyesinde bir adım ilerletir ve kavşaklara gelen 15 şeridin
durumunu (kuyruk, bekleme, hız, doluluk) `traffic.raw` topic'ine yazar. Spark bu kayıtları 20 saniyelik, 10 saniyede
bir kayan pencerelerde kavşak bazında özetler ve sonucu hem ClickHouse'a hem `traffic.metrics` topic'ine gönderir.
Karar servisi bu özetlere eşik kurallarını uygular, plan değişmesi gerekiyorsa kararı `signal.decisions` topic'ine
bırakır. Kararı SUMO'da yine producer uygular, çünkü SUMO'ya TraCI ile tek bir istemci bağlanabilir. Böylece analiz
(Spark), karar (karar servisi) ve uygulama (producer) ayrı servislerde kalır. Grafana ise ClickHouse'tan beslenen
panoda kavşakların anlık durumunu, seçili planı, kontrol değişikliklerinin zaman çizelgesini ve uçtan uca gecikmeyi
gösterir.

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

### Tanıtım koşusunu izlemek

`docker compose up -d` tüm sistemi başlatır ve tanıtım için bir simülasyon koşusu yapar: `yogun` senaryosu,
adaptif kontrol, 5 kat hız. Producer Spark'ın hazırlanması için 2 dakika bekler, koşu ise 12 dakika
sürer (toplam yaklaşık 14 dakika).

Koşu sırasında `docker logs -f producer` çıktısında her 300 simülasyon saniyesinde bir ilerleme satırı, karar
uygulandığında da şuna benzer bir satır görülür:

```
[karar uygulandi] t=1183 sn K2: sabit -> ana_yol | uctan uca gecikme=15603 ms | 2 pencere yuksek (kuyruk=9, bekleme=24.2 sn)
```

Talep artışı 900. simülasyon saniyesinde başladığı için ilk kararlar genellikle 1100–1500. saniyeler arasında,
yani koşu başladıktan yaklaşık 6 dakika sonra gelir. Aynı anda Grafana'da (`http://localhost:3000`) "Trafik Sinyal
Kontrol - Genel Bakış" panosu açılıp üstteki listeden koşu seçilirse kuyrukların büyüdüğü, planın `sabit`'ten
`ana_yol`'a geçtiği ve yoğunluk azalınca geri döndüğü canlı olarak izlenebilir.

![Grafana panosu](rapor/sekiller/grafana_pano.jpg)

Koşu bitince özet satırı
`results/compose/runs.csv` dosyasına ve ClickHouse'taki `run_summary` tablosuna yazılır.

Başka bir senaryo ya da mod için:

```bash
docker compose run --rm -e SCENARIO=kapasite_azalmasi -e CONTROL_MODE=adaptive producer
```

Senaryolar: `normal`, `yogun` (talep artışı), `kapasite_azalmasi` (şerit kapanması). Modlar: `fixed`, `adaptive`.
Seed `-e SEED=2` ile, simülasyon süresi `-e DURATION_S=1500` ile değiştirilebilir.

## Çalışma alanı ve senaryolar

Çalışma alanı Kocaeli, İzmit'te Doğu Kışla ve Gazi Mustafa Kemal Bulvarı çevresidir (yaklaşık 900 m × 650 m).
Yol geometrisi OpenStreetMap'ten alınıp `netconvert` ile SUMO ağına dönüştürülmüştür. Kontrol edilen kavşaklar
batıdan doğuya K1 (Bağdat Cd., Doğu Kışla), K2 (Gazi Mustafa Kemal Blv. / Kavaklar Cd.) ve K3 (Gazi Mustafa Kemal
Blv. / Adnan Menderes Blv.) olup K1–K2 arası yaklaşık 375 m, K2–K3 arası yaklaşık 200 m'dir.

![Çalışma alanı](rapor/sekiller/ag_haritasi.png)

Trafik talebi sentetiktir ve seed ile tekrarlanabilir; normal senaryoda ağa saatte yaklaşık 1500 araç girer. Talep
artışı senaryosunda batıdan doğuya ana hattaki akış 15. ile 45. dakikalar arasında saatte 500'den 1100 araca çıkar.
Kapasite azalması senaryosunda ise talep normal kalır, ancak aynı aralıkta K2'nin batı girişindeki bir şerit
kapatılır. Her kavşak için iki sinyal planı vardır: iki yöne eşit yeşil veren `sabit` ve ana yola daha uzun yeşil
veren `ana_yol` (döngü ikisinde de 90 sn). Ayrıntılar: [sumo/README.md](sumo/README.md).

## Karar kuralları

Her pencerede kavşağın en uzun şerit kuyruğu 8 aracı ya da ortalama bekleme 40 sn'yi bulursa yoğunluk yüksek,
kuyruk 5 aracın ve bekleme 20 sn'nin altındaysa düşük sayılır. Arka arkaya 2 yüksek pencerede `ana_yol` planına
geçilir, arka arkaya 10 düşük pencerede `sabit` plana dönülür ve plan değiştikten sonra 6 pencere boyunca yeni karar
verilmez. Geçişin hızlı, dönüşün yavaş olması (hysteresis) ve bu bekleme süresi ışığın sürekli plan değiştirmesini
önler. Eşikler ortam değişkenleriyle değiştirilebilir; seçilme gerekçeleri [controller/README.md](controller/README.md)
dosyasındadır.

## Sonuçlar

Üç senaryo, sabit zamanlı ve adaptif kontrol altında üçer seed ile toplam 18 kez koşturulmuştur. Aynı seed aynı araç
girişlerini ürettiği için iki kontrol yaklaşımı birebir aynı trafikle karşılaştırılmıştır. Adaptif kontrolün sabit
zamanlıya göre iyileşmesi (3 seed ortalaması):

| Gösterge | Normal | Talep artışı | Kapasite azalması |
|---|---:|---:|---:|
| Ortalama bekleme süresi | %1.9 | %62.2 | %19.7 |
| Ortalama seyahat süresi | %0.6 | %35.4 | %7.7 |
| Araç başına durma | %1.0 | %51.3 | %17.4 |
| Geçen araç sayısı | %0.0 | %5.1 | %0.1 |
| Ortalama hız | %0.4 | %16.0 | %4.6 |

![Adaptif kontrolün iyileşmesi](analysis/output/fig_improvement.png)

![Senaryolara göre göstergeler](analysis/output/fig_all_metrics.png)

Adaptif kontrol yoğunluk olan senaryolarda belirgin bir iyileşme sağlarken normal trafikte neredeyse hiç devreye
girmemiş ve hiçbir göstergede sabit zamanlı kontrolün gerisine düşmemiştir. En büyük fark talep artışında
görülmüş; ortalama bekleme 87 sn'den 33 sn'ye inmiş, araç başına durma sayısı yarıya düşmüştür. Ayrıntılı tablolar
(ortalama ± standart sapma) [analysis/output/summary.md](analysis/output/summary.md) dosyasındadır.

### Kontrol kararları

9 adaptif koşuda toplam 44 plan değişikliği uygulanmıştır: normal senaryoda 7, talep artışında 17, kapasite
azalmasında 20. Kararların 24'ü K1'de, 20'si K2'de verilmiş; ana akış K3'e K1 ve K2'de düzenlenmiş olarak geldiği
için K3 hiç plan değiştirmemiştir. Aşağıdaki şekil talep artışı senaryosunun bir koşusunda her kavşakta çalışan
planı gösterir (mavi `sabit`, turuncu `ana_yol`):

![Plan değişiklikleri zaman çizelgesi](rapor/sekiller/karar_zaman_cizelgesi.png)

### Sistem performansı

Uçtan uca gecikme, bir kararın dayandığı son şerit kaydının SUMO'da üretildiği an ile kararın SUMO'da uygulandığı
an arasındaki süredir ve 44 kararda şöyle ölçülmüştür:

| Aşama | Ortalama süre |
|---|---:|
| Kayıt üretimi → Spark pencere sonucu | 15.17 sn |
| Spark sonucu → karar | 0.26 sn |
| Karar → SUMO'da uygulanma | 0.18 sn |
| **Toplam** | **15.60 sn** |

Gecikmenin neredeyse tamamı Spark'ın pencereyi kapatıp watermark süresini beklemesinden gelir. Producer saniyede
yaklaşık 75 kayıt üretirken Spark ortalama 696 kayıt/sn işleyebilmekte, yani gelen verinin yaklaşık 9 katı
kapasiteyle çalışmaktadır. Pencereler her kavşakta 10 sn arayla kesintisiz üretilmiş, eksik pencere oluşmamıştır.

Deneylerin tamamını yeniden koşturmak için [experiments/README.md](experiments/README.md), tablo ve grafikleri
üretmek için [analysis/README.md](analysis/README.md) dosyasına bakılabilir.

## Klasör yapısı

| Klasör | İçerik |
|---|---|
| `sumo/` | OSM haritası, SUMO ağı, kavşak tanımları, sinyal planları ve senaryolar |
| `producer/` | SUMO'yu TraCI ile yürüten, veriyi Kafka'ya gönderen ve kararları uygulayan servis |
| `spark/` | Pencere tabanlı gösterge hesabı yapan Spark Structured Streaming işi |
| `controller/` | Eşik tabanlı karar servisi |
| `clickhouse/` | Tablo tanımları (`init.sql`) |
| `grafana/` | Veri kaynağı ve pano tanımları |
| `experiments/` | 18 koşuluk deneyi çalıştıran betik |
| `analysis/` | Sonuç tabloları, grafikler ve veri hattı raporu |
| `results/` | Deney koşularının özetleri (`runs.csv`) |
| `rapor/` | Proje raporu ve şekiller |
| `tools/` | Test için sahte veri üreticisi ve yardımcı betikler |

## Kullanılan Araçlar

SUMO 1.29.0 (TraCI, sumolib), OpenStreetMap, Python 3.12, Apache Kafka 4.3.2, Apache Spark 3.5.10 (Structured
Streaming), ClickHouse 26.8, Grafana 13.3.3, Docker Compose, Git. Python kütüphaneleri: confluent-kafka,
clickhouse-connect, pandas, matplotlib.
