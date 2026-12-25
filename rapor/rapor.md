# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Yazılım Geliştirme Laboratuvarı I, Proje II

## Özet

Bu çalışmada, İzmit'te birbirine bağlı üç sinyalize kavşaktan oluşan gerçek bir yol ağı üzerinde, trafik
durumunu veri akışı üzerinden izleyen ve sinyal planını eşik kurallarıyla seçen bir prototip geliştirilmiştir.
SUMO'dan TraCI ile okunan şerit verisi Kafka'ya aktarılmakta, Spark Structured Streaming ile kayan pencerelerde
kavşak göstergelerine dönüştürülmekte, ayrı bir karar servisi bu göstergelere hysteresis ve minimum kontrol
aralığı içeren eşik kuralları uygulamakta ve seçilen plan TraCI ile simülasyona geri beslenmektedir.
Üç senaryo (normal, talep artışı, kapasite azalması) üçer farklı seed ile hem sabit zamanlı hem adaptif kontrol
altında koşturulmuştur. Adaptif kontrol, ortalama bekleme süresini talep artışında %62.2, kapasite azalmasında
%19.7 azaltmış; normal trafikte ise sabit plana yakın kalmıştır (%1.9). Verinin üretilmesinden kararın
uygulanmasına kadar geçen uçtan uca gecikme ortalama 15.6 sn ölçülmüştür.

## 1. Problem Tanımı ve Amaç

Sabit zamanlı sinyal planları, gün içindeki ortalama talebe göre bir kez ayarlanır ve kısa süreli ya da bölgesel
değişimlere uyum sağlayamaz. Bir yönde talep aniden arttığında veya bir şerit kapandığında, yeşil süresi
ihtiyacı karşılamayan yaklaşımlarda kuyruk birikir. Bağlantılı kavşaklarda bu kuyruk bir sonraki kavşağa da taşınır.

Bu projenin amacı:

1. Bağlantılı kavşaklardan gelen akış verisini yakın gerçek zamanlı olarak işleyen bir veri hattı kurmak,
2. Makine öğrenmesi kullanmadan, ölçülebilir göstergelere dayalı bir eşik kontrol mekanizması geliştirmek,
3. Bu mekanizmayı sabit zamanlı kontrolle aynı koşullar altında karşılaştırıp hem trafik performansına hem de
   sistem gecikmesine etkisini ölçmektir.

## 2. Seçilen Gerçek Konum

Çalışma alanı Kocaeli, İzmit'te Doğu Kışla ve Gazi Mustafa Kemal Bulvarı çevresidir. Alan sınırı boylam
29.949–29.9595, enlem 40.7635–40.7695'tir (yaklaşık 900 m × 650 m). Bu bölge, bir ana arter üzerinde
kısa aralıklarla dizilmiş sinyalize kavşaklar içerdiği için seçilmiştir. Ana arterde bir kavşakta oluşan kuyruk
diğer kavşakları doğrudan etkiler.

| Kavşak | Konum | Komşu kavşağa uzaklık |
|---|---|---|
| K1 | Bağdat Cd. / Hacı Bahattin Yatağan Sk. (Doğu Kışla) | K2'ye ~375 m |
| K2 | Gazi Mustafa Kemal Blv. / Kavaklar Cd. | K3'e ~200 m |
| K3 | Gazi Mustafa Kemal Blv. / Adnan Menderes Blv. | |

Batıdan doğuya giden ana akış üç kavşaktan sırayla geçer.

![Şekil 1. Çalışma alanının SUMO ağı ve kontrol edilen kavşaklar](sekiller/ag_haritasi.png)

Şekil 1. SUMO ağında K1-K3 kavşakları ve aralarındaki ana arter (sumo-gui).

## 3. Veri ve Senaryo Hazırlama

### 3.1 Yol ağı

Harita OpenStreetMap'ten indirilmiş ve SUMO'nun `netconvert` aracıyla simülasyon ağına dönüştürülmüştür
(`sumo/map/izmit.netccfg`). Dönüşümde yalnızca binek araç yolları tutulmuş, alan dışına taşan ve ağa bağlı
olmayan parçalar atılmıştır. Birbirine çok yakın OSM düğümleri tek kavşakta birleştirilmiş, sinyaller OSM
etiketlerinden tanınmıştır. Ortaya çıkan ağda 160 kavşak, 356 yol parçası ve 6 sinyalize kavşak vardır.
Bunlardan birbirine bağlı üçü (K1-K3) izlenmekte ve kontrol edilmektedir.

### 3.2 Trafik talebi

Gerçek sayım verisi kullanılmamıştır. Talep, sentetik ve tekrarlanabilir biçimde SUMO akışlarıyla (`flow`)
üretilmiştir. Akışlar `period="exp(λ)"` ile tanımlanmıştır: araçlar Poisson sürecine göre gelir ve ortalama
saatte 3600·λ araç girer. Simülasyonun rastgelelik tohumu (seed) aynı tutulduğunda araçların giriş zamanları
birebir aynı olur. Farklı seed'ler ise aynı ortalama talebin farklı örneklerini üretir.

Normal senaryoda ağa saatte yaklaşık 1500 araç girer:

| Akış | Güzergâh | araç/saat |
|---|---|---|
| Ana hat, batı → doğu | K1 → K2 → K3 | 500 |
| Ana hat, doğu → batı | K3 → K2 → K1 | 400 |
| Adnan Menderes Blv. → kuzey | K3 | 200 |
| Rafet Karacan → doğu | | 150 |
| Doğu → Adnan Menderes Blv. | K3 | 150 |
| Batı → Kavaklar Cd. | K1, K2 | 100 |

### 3.3 Senaryolar

Her senaryo 3600 simülasyon saniyesi sürer. Bozulma 900–2700 sn arasında uygulanır, böylece her koşuda
bozulmadan önceki, bozulma sırasındaki ve sonraki dönemler görülebilir.

| Senaryo | Tanım | Gerçek hayattaki karşılığı |
|---|---|---|
| Normal | Yukarıdaki talep, bozulma yok | Olağan trafik |
| Talep artışı (`yogun`) | Batıdan doğuya ana hattaki akış 900–2700 sn arasında 500'den 1100 araç/saate çıkar | Belirli bir yönde ani talep artışı (iş çıkışı, etkinlik) |
| Kapasite azalması | Talep normal. 900–2700 sn arasında K2'nin batı girişinde sağ şerit kapanır | Kaza, arıza ya da yol çalışması |

Başlangıçta "yan yoldan yüksek katılım" senaryosu da denenmiştir. Ancak bu senaryoda tıkanma, ağda kontrol
edilmeyen başka bir sinyalde (Demokrasi Blv.) oluşmuş ve araçlar K1-K3'e ulaşmadan beklemiştir
(ortalama giriş gecikmesi ~395 sn). K1-K3'teki plan değişikliği bu darboğazı etkileyemediği için senaryo,
kontrol edilen kavşaklarda etkisi ölçülebilen kapasite azalması senaryosuyla değiştirilmiştir.

### 3.4 Sinyal planları

Her kavşak için önceden tanımlı iki plan vardır (`sumo/tls_plans.add.xml`). İkisinde de döngü 90 sn'dir.

| Plan | Ana yol yeşili | Yan yol yeşili | Kullanım |
|---|---|---|---|
| `sabit` | 42 sn (K1), 39 sn (K2, K3) | ana yolla aynı | Sabit zamanlı kontrol; her koşu bu planla başlar |
| `ana_yol` | 60 sn (K1), 57 sn (K2, K3) | 24 sn (K1), 21 sn (K2, K3) | Ana yolda yoğunluk olduğunda seçilir |

`sabit` plan, netconvert'in ürettiği varsayılan planın aynısıdır. SUMO birden fazla plan yüklendiğinde son
yükleneni aktif yaptığı için bu plan dosyada en sona konmuş, producer da koşu başında bütün kavşakları
ayrıca bu plana almıştır.

## 4. Yazılım Mimarisi

Sistem, her biri kendi Docker konteynerinde çalışan altı servisten oluşur. Servisler birbirini doğrudan
çağırmaz. Aralarındaki bütün veri alışverişi Kafka topic'leri ve ClickHouse tabloları üzerinden yapılır. Böylece bir
servis durup yeniden başladığında diğerleri çalışmaya devam eder ve her katman ayrı ayrı değiştirilebilir.

![Şekil 2. Genel mimari](sekiller/mimari.png)

Şekil 2. Genel mimari. Mavi oklar analiz yolunu, turuncu oklar kontrol yolunu, gri oklar saklama ve izlemeyi gösterir.

Sistemde iki ayrı yol vardır:

- **Analiz yolu** (SUMO → Kafka → Spark): ham şerit verisi kavşak bazlı göstergelere dönüştürülür. Spark yalnızca
  ölçer, karar vermez.
- **Kontrol yolu** (Spark çıktısı → karar servisi → producer → SUMO): göstergelere eşik kuralları uygulanır ve
  seçilen plan simülasyona geri beslenir.

Proje tanımının istediği gibi analiz ve kontrol katmanları ayrı servislerdir. Spark'taki pencere hesabı değişse de
karar servisi aynı mesaj biçimini okuduğu sürece etkilenmez. Eşikler değişse de Spark'a dokunmak gerekmez.

**Veri akışı.** Bir şerit kaydının izlediği yol şöyledir:

1. Producer her simülasyon saniyesinde K1-K3'e bağlı 15 şeridin durumunu TraCI ile okur ve her şerit için bir JSON
   kaydını `traffic.raw` topic'ine yazar. Kayıt üretildiği anın zaman damgasını (`event_time`) taşır.
2. Spark bu topic'i sürekli okur. Kayıtları kavşak ve zaman penceresine göre gruplayıp ortalama kuyruk, bekleme,
   hız ve doluluk gibi göstergeleri hesaplar.
3. Kapanan her pencerenin özeti iki yere yazılır: arşiv ve görselleştirme için ClickHouse'taki `traffic_metrics`
   tablosuna, karar için `traffic.metrics` topic'ine.
4. Karar servisi `traffic.metrics` topic'ini okur, eşik kurallarını uygular ve plan değişmesi gerekiyorsa kararı
   `signal.decisions` topic'ine yazar.
5. Producer bu topic'i dinler, kararı bir sonraki simülasyon adımında SUMO'da uygular. Karar günlüğünü ve
   uçtan uca gecikmeyi ClickHouse'a yazar.
6. Grafana ClickHouse'u 5 saniyede bir sorgulayarak kavşakların durumunu, seçili planı ve gecikmeyi gösterir.

| Servis | Görevi | Okuduğu | Yazdığı |
|---|---|---|---|
| `producer` | SUMO'yu yürütür, şerit verisini gönderir, kararları uygular | `signal.decisions` | `traffic.raw`, `signal_decisions`, `latency_log`, `run_summary` |
| `kafka` | Servisler arası mesaj taşıma | | |
| `spark` | Pencere tabanlı gösterge hesabı | `traffic.raw` | `traffic.metrics`, `traffic_metrics`, `pipeline_stats` |
| `controller` | Eşik tabanlı plan kararı | `traffic.metrics` | `signal.decisions` |
| `clickhouse` | Gösterge, karar ve gecikme kayıtlarının saklanması | | |
| `grafana` | Gerçek zamanlı izleme paneli | ClickHouse tabloları | |

Tabloda nokta içeren adlar Kafka topic'leri, alt çizgili adlar ClickHouse tablolarıdır.

### 4.1 Producer (SUMO → Kafka)

Producer, SUMO'yu TraCI ile adım adım yürüten Python servisidir. Her simülasyon saniyesinde K1-K3'e gelen
15 şeridin her biri için bir kayıt üretir ve `traffic.raw` topic'ine gönderir. Kayıtta duran araç sayısı
(kuyruk), araç sayısı, ortalama hız, bekleme süresi, doluluk ve kavşakta çalışan plan bulunur. Şeritler ve
geldikleri yön (K, B, G, D) kodda yazılı değildir. Producer bunları kavşak kimliklerinden
(`sumo/intersections.json`) ve şerit geometrisinden kendisi bulur. Bu sayede başka bir ağa geçmek için yalnızca bu
dosyanın değişmesi yeterlidir.

Şerit boşken SUMO ortalama hız olarak şeridin hız sınırını döndürür. Bu değer ortalamayı yükselttiği için
boş şeritlerde hız gönderilmez (`null`).

Spark pencereleri gerçek saate göre açtığı için simülasyon ayarlanabilir bir hızla ilerletilir. Deneylerde 5 kat
hız kullanılmıştır: gerçek 1 saniyede 5 simülasyon saniyesi geçer, bir saatlik koşu 12 dakika sürer.

SUMO'ya TraCI ile yalnızca bir istemci bağlanabildiği için karar servisinin kararlarını da producer uygular.
Adaptif modda producer `signal.decisions` topic'ini dinler, kendi koşusuna ait kararı bir sonraki simülasyon
adımında `setProgram` ile uygular ve ClickHouse'a karar günlüğü (`signal_decisions`) ile gecikme kaydı
(`latency_log`) yazar. Böylece analiz (Spark), karar (karar servisi) ve uygulama (producer) ayrı servislerde kalır.

### 4.2 Kafka

Kafka, servisler arasındaki bütün mesajları taşır. Tek düğümlü olarak KRaft modunda çalışır, yani ayrı bir
ZooKeeper servisine gerek yoktur. Konteyner içindeki servisler `kafka:9092`, bilgisayardan bağlanan araçlar
(örneğin hata ayıklama betikleri) `localhost:9094` adresini kullanır. Bunun için iki ayrı dinleyici (listener)
tanımlanmıştır.

Topic'ler, sistem açılırken tek seferlik çalışan `kafka-init` servisi tarafından oluşturulur. Kafka'nın otomatik
topic oluşturma özelliği kapatılmıştır. Böylece yanlış yazılmış bir topic adı fark edilmeden yeni bir topic açmaz,
hata hemen görülür.

| Topic | Üreten | Tüketen | Mesaj | Anahtar |
|---|---|---|---|---|
| `traffic.raw` | producer | Spark | Bir şeridin bir simülasyon saniyesindeki durumu | şerit |
| `traffic.metrics` | Spark | karar servisi | Bir kavşağın bir penceredeki göstergeleri | kavşak |
| `signal.decisions` | karar servisi | producer | Plan değişikliği kararı ve gerekçesi | kavşak |

Mesajlar JSON biçimindedir. Örnek bir `traffic.raw` kaydı:

```json
{"run_id": "yogun-adaptive-s1-...", "scenario": "yogun", "mode": "adaptive", "seed": 1,
 "sim_time": 1250, "event_time": 1798293612345, "intersection_id": "K2", "lane_id": "K2_W_0",
 "halting_count": 7, "vehicle_count": 9, "mean_speed": 1.8, "waiting_time": 41.0,
 "occupancy": 0.42, "current_program": "sabit"}
```

Her mesaj koşu kimliğini (`run_id`) taşıdığı için art arda yapılan koşuların verisi birbirine karışmaz. Karar
servisi her koşu ve kavşak için ayrı bir durum tutar, producer da yalnızca kendi koşusuna ait kararları uygular. Her topic tek bölümlü (partition) tutulmuştur.
Veri hızı saniyede yüz kaydın altında olduğu için tek bölüm yeterlidir ve mesajların sırası korunur.

### 4.3 Spark Structured Streaming

Spark işi, `traffic.raw` topic'indeki ham şerit kayıtlarını kavşak bazlı göstergelere dönüştürür. PySpark ile
yazılmıştır ve Spark 3.5.10 üzerinde, tek konteynerde iki çekirdek kullanan yerel modda (`local[2]`) çalışır.
Kafka'dan okuma için Spark'ın resmi Kafka bağlayıcısı (`spark-sql-kafka-0-10`) kullanılır.

**İşleme adımları:**

1. **Okuma ve ayrıştırma.** Kafka'dan gelen her mesajın JSON içeriği sabit bir şemaya göre sütunlara açılır.
   Kavşak kimliği ya da zaman damgası olmayan bozuk kayıtlar atılır.
2. **Olay zamanı.** Pencereler mesajın Kafka'ya ulaştığı ana göre değil, producer'ın kaydı ürettiği ana
   (`event_time`) göre açılır. Böylece Kafka'da kısa bir gecikme olsa bile kayıt doğru pencereye düşer.
3. **Pencereleme.** Kayıtlar 20 saniyelik, 10 saniyede bir kayan pencerelerde (sliding window) toplanır.
   Gruplama anahtarı `run_id, scenario, mode, seed, intersection_id` olduğu için her koşunun her kavşağı ayrı
   hesaplanır.
4. **Watermark.** Spark, bir pencere kapandıktan sonra geç gelebilecek kayıtlar için 5 saniye daha bekler.
   Bu süre geçince pencere kesinleşir ve sonucu bir kez yazılır (`append` çıktı modu). Böylece aynı pencere için
   ClickHouse'a birden fazla satır yazılmaz. Watermark'tan sonra gelen kayıtlar dikkate alınmaz.
5. **Yazma.** Her mikro-grupta (5 sn'de bir) kesinleşen pencereler `foreachBatch` ile iki yere yazılır:
   ClickHouse'taki `traffic_metrics` tablosuna ve karar servisi için `traffic.metrics` topic'ine.

Spark'ın ilerleme durumu bir kontrol noktası (checkpoint) dizininde tutulur. İş yeniden başladığında Kafka'da
kaldığı yerden devam eder.

**Hesaplanan göstergeler** (her kavşak ve her pencere için):

| Sütun | Hesap | Anlamı |
|---|---|---|
| `queue_length` | `avg(halting_count)` | Şerit başına ortalama kuyruk (duran araç sayısı) |
| `max_queue_length` | `max(halting_count)` | Penceredeki en uzun tek şerit kuyruğu |
| `avg_wait_time` | `avg(waiting_time)` | Şerit başına ortalama bekleme süresi (sn) |
| `avg_speed` | `avg(mean_speed)` | Ortalama hız (m/sn). Boş şeritler hesaba katılmaz |
| `occupancy` | `avg(occupancy)` | Ortalama şerit doluluğu (0-1) |
| `avg_vehicle_count` | `avg(vehicle_count)` | Şerit başına ortalama araç sayısı |
| `record_count` | `count(*)` | Penceredeki kayıt sayısı (verinin eksiksiz gelip gelmediğini gösterir) |
| `last_event_time` | `max(event_time)` | Penceredeki en son kaydın üretildiği an (gecikme ölçümü için) |

Ortalamalar, kavşağın şeritleri ve penceredeki saniyeler üzerinden birlikte alınır. Bir kavşağın bütün şeritleri
bir pencere boyunca boşsa ortalama hız tanımsızdır ve `NULL` olarak saklanır. Bu değer 0 yazılmamıştır, çünkü
0 hız "trafik tamamen durdu" anlamına gelir ve tam tersi bir durumu gösterirdi.

**Pencere ayarlarının etkisi.** Pencere uzunluğunun neden 20 sn seçildiği Bölüm 5.4'te anlatılmıştır. Kayma
süresi (10 sn) kararın ne sıklıkla güncellendiğini belirler: her kavşak için 10 saniyede bir yeni gösterge üretilir.
Watermark ve pencere uzunluğu, bir pencerenin sonucunun en erken ne zaman yayınlanabileceğini belirler. Bir
pencerenin son kaydı pencere bitimine yakın üretilir. Sonuç, pencere bitiminden sonra watermark süresi (5 sn) dolduğunda kesinleşir. Spark watermark'ı bir
mikro-grubun sonunda güncellediği için kesinleşen pencere bir sonraki mikro-grupta yazılır. Mikro-gruplar 5 sn'de bir
tetiklendiğinden bu, 5-10 sn'lik ek bekleme demektir. Bölüm 7.3'te ölçülen yaklaşık 15 sn'lik Spark gecikmesi
bu bekleme sürelerinin toplamıdır. Bütün süreler ortam değişkenleriyle (`WINDOW_DURATION`,
`SLIDE_DURATION`, `WATERMARK`) değiştirilebilir.

### 4.4 Karar servisi

Karar servisi, Spark'ın kavşak bazlı pencere özetlerini `traffic.metrics` topic'inden okuyan bağımsız bir
Python servisidir. Eşik kurallarını uygular ve plan değişikliği gerekiyorsa kararı `signal.decisions` topic'ine
yazar. Her karar; kavşak, eski ve yeni plan, yoğunluk seviyesi, gerekçe ve zaman damgalarını içerir. Kurallar
Bölüm 5'te anlatılmıştır. Eşiklerin tamamı ortam değişkenleriyle değiştirilebilir, kod içinde sabit değildir.

### 4.5 ClickHouse ve Grafana

**ClickHouse** sütun tabanlı bir analitik veritabanıdır. Zaman damgalı çok sayıda satırın hızla eklenmesi ve
zaman aralığına göre özetlenmesi için uygun olduğundan seçilmiştir. Tablolar ClickHouse ilk kez başladığında
`clickhouse/init.sql` dosyasıyla otomatik oluşturulur ve veriler bir Docker volume'ünde kalıcı tutulur.

| Tablo | Yazan | İçerik |
|---|---|---|
| `traffic_metrics` | Spark | Her kavşağın her penceredeki göstergeleri (Bölüm 4.3) |
| `signal_decisions` | producer | Her plan değişikliği: karar ve uygulama anı, eski/yeni plan, seviye, gerekçe |
| `latency_log` | producer | Her karar için üretim, Spark, karar ve uygulama zamanları ile uçtan uca gecikme |
| `pipeline_stats` | Spark | Her mikro-grupta işlenen kayıt sayısı ve saniyede işlenen kayıt |
| `run_summary` | producer | Koşu sonunda SUMO `tripinfo` çıktısından hesaplanan özet göstergeler |

Tabloların hepsi `MergeTree` motorunu kullanır ve önce koşu kimliğine (`run_id`), sonra kavşağa ve zamana göre
sıralanır. Grafana'nın ve analiz betiklerinin sorguları hep tek bir koşu ve zaman aralığı için yapıldığından bu
sıralama sorguların yalnızca ilgili bölümü okumasını sağlar. Kavşak, senaryo ve mod gibi az sayıda farklı değer
alan sütunlar `LowCardinality` tipindedir. Bu tip, tekrar eden metinleri sözlükle saklayarak yer kazandırır.

**Grafana** paneli ClickHouse'a resmi ClickHouse eklentisiyle bağlanır. Veri kaynağı ve pano, dosyalardan otomatik
yüklenir (provisioning). Sistem açıldığında `http://localhost:3000` adresinde elle hiçbir ayar yapmadan hazırdır.
Pano 5 saniyede bir yenilenir. Üstteki listeden izlenecek koşu seçilir.

| Panel | Gösterdiği | Kaynak |
|---|---|---|
| K1 / K2 / K3 anlık kuyruk | Her kavşağın son penceredeki kuyruğu (renkli gösterge) | `traffic_metrics` |
| Seçili sinyal planı | Her kavşakta o an çalışan plan | `signal_decisions` |
| Kuyruk, bekleme, hız, doluluk | Kavşak başına zaman serileri (4 panel) | `traffic_metrics` |
| Kontrol değişiklikleri zaman çizelgesi | Her kavşakta devredeki planın zamana göre değişimi | `traffic_metrics`, `signal_decisions` |
| Uçtan uca gecikme | Üretimden kararın uygulanmasına geçen ortalama süre | `latency_log` |
| Spark işleme gecikmesi | Pencerenin son kaydı ile Spark sonucunun yazılması arası | `traffic_metrics` |
| İşlenen kayıt / saniye | Spark'ın veri işleme hızı | `pipeline_stats` |
| Karar günlüğü | Son 20 plan değişikliği ve gerekçesi | `signal_decisions` |

Paneldeki kuyruk renkleri (yeşil, turuncu, kırmızı) yalnızca görseldir. Plan değişikliğini tetikleyen eşikler
karar servisindedir. Bu sayede izleme katmanı da kontrol katmanından ayrı tutulmuştur.

![Şekil 3. Grafana paneli](sekiller/grafana_pano.jpg)

Şekil 3. Talep artışı senaryosunun adaptif koşusunda (seed 1) Grafana paneli. Üstte kavşakların anlık kuyruğu ve
seçili plan, ortada kavşak başına kuyruk, bekleme, hız ve doluluk, altta plan değişikliği zaman çizelgesi, gecikme,
işlenen kayıt/saniye ve karar günlüğü görülmektedir.

### 4.6 Docker Compose

Kafka, ClickHouse, Grafana, Spark, karar servisi ve producer tek bir `docker compose up -d` komutuyla
başlatılır. Producer imajında SUMO 1.29.0 pip paketi olarak kuruludur, bu yüzden bilgisayara ayrıca SUMO
kurmak gerekmez. Bütün ayarlar (topic adları, adresler, pencere süreleri, eşikler, senaryo) ortam
değişkenleriyle verilir.

Ayarlar `.env` dosyasından okunur. Dosya yoksa `docker-compose.yml` içindeki varsayılanlar kullanılır.
Bu varsayılanlar deneylerde kullanılan değerlerle aynıdır, bu yüzden projeyi yeni indiren biri hiçbir ayar
yapmadan deneylerdeki koşulları elde eder. Örnek değerler `.env.example` dosyasında açıklamalarıyla birlikte verilmiştir.

**Başlatma sırası.** Servislerin hazır olmadan birbirine bağlanmaya çalışmaması için `depends_on` koşulları ve
sağlık kontrolleri (healthcheck) kullanılmıştır:

| Servis | Başlamadan önce beklediği | Sağlık kontrolü |
|---|---|---|
| `kafka` | | Kafka'ya API isteği atılabiliyor mu |
| `clickhouse` | | `/ping` adresi yanıt veriyor mu |
| `kafka-init` | Kafka sağlıklı | (topic'leri oluşturup kapanır) |
| `grafana` | ClickHouse sağlıklı | `/api/health` adresi yanıt veriyor mu |
| `spark` | `kafka-init` başarıyla bitti, ClickHouse sağlıklı | |
| `controller` | `kafka-init` başarıyla bitti | |
| `producer` | `kafka-init` bitti, ClickHouse sağlıklı, Spark ve karar servisi başladı | |

Spark'ın Kafka bağlayıcısını yükleyip ilk sorguyu başlatması ilk açılışta 90 sn'ye kadar sürebilir. Spark yalnızca
kendisi başladıktan sonra gelen kayıtları okuduğu için (`startingOffsets=latest`), producer başladıktan sonra
120 sn bekler (`START_DELAY_S`). Böylece simülasyonun ilk saniyelerinin verisi kaybolmaz (Bölüm 7.3).

**Hata durumunda davranış.** Spark bir hatayla durursa Docker onu yeniden başlatır (`restart: on-failure`) ve iş
kontrol noktasından devam eder. Karar servisi, Kafka, ClickHouse ve Grafana da beklenmedik bir şekilde kapanırlarsa
kendiliğinden yeniden başlatılır (`unless-stopped`). Bu, örneğin bilgisayar yeniden açıldığında Spark'ın Kafka'dan
önce kalkıp hata vermesi gibi durumlarda sistemin elle müdahale olmadan toparlanmasını sağlar.
Producer ise bir koşu yapıp kapanan bir servistir (`restart: "no"`). Varsayılan olarak talep artışı senaryosunu
adaptif modda koşar. Başka bir koşu şu komutla başlatılır:

```
docker compose run --rm -e SCENARIO=normal -e CONTROL_MODE=fixed -e SEED=2 producer
```

**Portlar ve kalıcı veri.**

| Servis | Bilgisayardan erişim | Kalıcı veri (volume) |
|---|---|---|
| Grafana | `http://localhost:3000` | `grafana_data` |
| ClickHouse | `http://localhost:8123` (HTTP arayüzü) | `clickhouse_data` |
| Kafka | `localhost:9094` | (yok, mesajlar geçicidir) |
| Spark | (dışarı açık değil) | `spark_ivy` (indirilen Kafka bağlayıcısı) |
| producer, controller | (dışarı açık değil) | koşu özetleri `results/compose/` klasörüne yazılır |

Servisler kendi aralarında Docker'ın oluşturduğu iç ağ üzerinden servis adlarıyla (`kafka:9092`,
`clickhouse:8123`) haberleşir. Dışarı yalnızca kullanıcının erişmesi gereken portlar açılmıştır.

## 5. Eşik (Threshold) Mantığı

### 5.1 Yoğunluk seviyeleri

Her pencere için her kavşağın yoğunluk seviyesi iki göstergeden belirlenir: penceredeki en uzun şerit kuyruğu
(`max_queue_length`) ve şerit başına ortalama bekleme süresi (`avg_wait_time`).

| Seviye | Koşul |
|---|---|
| Yüksek | en uzun kuyruk ≥ 8 araç **veya** ortalama bekleme ≥ 40 sn |
| Düşük | en uzun kuyruk ≤ 5 araç **ve** ortalama bekleme ≤ 20 sn |
| Orta | diğer durumlar |

Kuyruk için ortalama yerine en uzun şerit kullanılmıştır. Bir kavşakta tek bir yaklaşım tıkandığında, boş
şeritler ortalamayı düşürüp tıkanıklığı gizlemektedir.

### 5.2 Karar kuralları

- **2 ardışık yüksek pencere** → `ana_yol` planı
- **10 ardışık düşük pencere** → `sabit` plana dönüş
- Plan değiştikten sonra **en az 6 pencere** yeni karar verilmez (minimum kontrol aralığı)

Plana geçiş ve plandan dönüş için farklı eşikler kullanılmıştır (hysteresis). Geçiş hızlıdır (2 pencere),
dönüş ise yavaştır (10 pencere). Yoğunluk bir an düşüp tekrar yükseldiğinde plan sürekli değişip durmaz.
Minimum kontrol aralığı da yeni planın etkisini göstermesine zaman tanır. Bir kavşakta trafik orta seviyedeyse
mevcut plan korunur.

### 5.3 Eşiklerin belirlenmesi

Eşikler, sabit planla koşturulan üç senaryonun (3 seed) pencere bazlı kuyruk ve bekleme dağılımlarından
seçilmiştir. Normal senaryoda en uzun kuyruk pencerelerin %90'ında 6 aracın, bekleme ise 35 sn'nin altında
kalmıştır. Yoğunluk dönemlerinde K2'de kuyruk 8-12 araca, K1'de bekleme 44 sn ve üstüne çıkmıştır.
Eşikler bu iki durumu ayıracak biçimde belirlenmiştir.

### 5.4 Pencere uzunluğu

Spark penceresi en az bir sinyal döngüsünü (90 sn) kapsamalıdır. Daha kısa bir pencere bazen döngünün kırmızı,
bazen yeşil kısmına denk gelir ve bekleme değeri pencereden pencereye zıplar. Bu durumda "ardışık yüksek
pencere" şartı oluşmaz. Nitekim ilk denemelerde kullanılan 10 sn'lik pencerede (5 kat hızda 50 simülasyon
saniyesi) K1 hiç tetiklenmemiştir. Bu nedenle 20 sn'lik pencere ve 10 sn'lik kayma kullanılmıştır. Her pencere
100 simülasyon saniyesini kapsar ve 10 sn'de bir (50 simülasyon saniyesi) güncellenir.

## 6. Deneysel Tasarım

| | |
|---|---|
| Senaryolar | Normal, talep artışı, kapasite azalması |
| Kontrol | Sabit zamanlı (`sabit` plan) ve eşik tabanlı adaptif |
| Seed | 1, 2, 3 |
| Süre | 3600 simülasyon saniyesi |
| Toplam | 3 × 2 × 3 = 18 koşu |

Karşılaştırmanın adil olması için iki kontrol yaklaşımında ağ, route dosyaları, simülasyon süresi, seed ve
başlangıç planı aynı tutulmuştur. Aynı seed aynı araç girişlerini ürettiği için, her senaryoda sabit ve adaptif
koşular birebir aynı trafik talebiyle karşılaştırılmıştır. Sonuçlar seed'ler üzerinden ortalama ve standart sapma
olarak verilmiştir. Yüzde iyileşme her seed için ayrı hesaplanıp ortalanmıştır (eşleştirilmiş karşılaştırma).

Sabit zamanlı koşularda kontrol olmadığı için veri hattına gerek yoktur. Bu koşular simülasyonu beklemeden
yürütmüştür. SUMO'nun ilerleyişi gerçek saatten bağımsız olduğundan bu, sonucu değiştirmez. Nitekim karar
servisinin hiç plan değiştirmediği bir adaptif koşu (normal, seed 3), sabit koşuyla birebir aynı sonucu vermiştir.

Göstergeler, SUMO'nun her araç için yolculuk sonunda yazdığı `tripinfo` çıktısından hesaplanmıştır:

| Gösterge | Tanım |
|---|---|
| Bekleme süresi | Araç başına, hızın 0.1 m/sn altında geçen toplam süre (sn) |
| Kuyruk uzunluğu | K1-K3 şeritlerinde duran araç sayısı; şerit ve saniye ortalaması |
| Seyahat süresi | Araç başına ağa giriş ile çıkış arasındaki süre (sn) |
| Throughput | Koşu boyunca hedefine ulaşan araç sayısı (araç/saat) |
| Ortalama hız | Araç başına yol uzunluğu / seyahat süresi (m/sn) |
| Duruş sayısı | Araç başına durma sayısı |

Kuyruk göstergesi boş şeritleri de içerdiği için küçük değerler alır (0.6–0.9 araç). Mutlak değerinden çok
iki kontrol yaklaşımı arasındaki fark anlamlıdır.

## 7. Sonuçlar

### 7.1 Trafik performansı

Tablo 1. Ortalama ± standart sapma (3 seed). İyileşme: adaptif kontrolün sabit zamanlıya göre yüzde farkı,
pozitif değer daha iyi demektir.

**Normal**

| Gösterge | Sabit zamanlı | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Bekleme süresi (sn) | 27.57 ± 0.91 | 27.04 ± 0.46 | +1.9 ± 1.7 |
| Kuyruk uzunluğu (araç) | 0.61 ± 0.01 | 0.60 ± 0.02 | +2.5 ± 2.1 |
| Seyahat süresi (sn) | 120.57 ± 2.35 | 119.90 ± 1.81 | +0.6 ± 0.5 |
| Throughput (araç/saat) | 1430 ± 38 | 1431 ± 38 | +0.0 ± 0.0 |
| Ortalama hız (m/sn) | 12.54 ± 0.16 | 12.59 ± 0.14 | +0.4 ± 0.4 |
| Duruş sayısı | 1.07 ± 0.03 | 1.06 ± 0.03 | +1.0 ± 2.3 |

**Talep artışı**

| Gösterge | Sabit zamanlı | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Bekleme süresi (sn) | 86.98 ± 3.71 | 32.90 ± 4.93 | +62.2 ± 4.6 |
| Kuyruk uzunluğu (araç) | 0.91 ± 0.04 | 0.70 ± 0.09 | +22.9 ± 9.6 |
| Seyahat süresi (sn) | 210.42 ± 3.79 | 135.83 ± 8.71 | +35.4 ± 3.1 |
| Throughput (araç/saat) | 1660 ± 42 | 1744 ± 48 | +5.1 ± 2.3 |
| Ortalama hız (m/sn) | 10.12 ± 0.21 | 11.74 ± 0.33 | +16.0 ± 3.3 |
| Duruş sayısı | 3.05 ± 0.03 | 1.48 ± 0.20 | +51.3 ± 7.1 |

**Kapasite azalması**

| Gösterge | Sabit zamanlı | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Bekleme süresi (sn) | 35.21 ± 0.92 | 28.27 ± 0.72 | +19.7 ± 1.2 |
| Kuyruk uzunluğu (araç) | 0.71 ± 0.02 | 0.58 ± 0.01 | +18.4 ± 2.1 |
| Seyahat süresi (sn) | 134.91 ± 3.14 | 124.58 ± 2.81 | +7.7 ± 0.5 |
| Throughput (araç/saat) | 1431 ± 40 | 1432 ± 38 | +0.1 ± 0.1 |
| Ortalama hız (m/sn) | 11.90 ± 0.23 | 12.45 ± 0.18 | +4.6 ± 0.7 |
| Duruş sayısı | 1.67 ± 0.06 | 1.38 ± 0.11 | +17.4 ± 4.8 |

![Şekil 4. Senaryolara göre göstergeler](../analysis/output/fig_all_metrics.png)

Şekil 4. Sabit zamanlı ve adaptif kontrol; çubuk ortalama, çizgi standart sapma, nokta tek seed.

![Şekil 5. Adaptif kontrolün yüzde iyileşmesi](../analysis/output/fig_improvement.png)

Şekil 5. Adaptif kontrolün sabit zamanlıya göre yüzde iyileşmesi.

### 7.2 Kontrol kararları

18 koşunun 9'u adaptiftir ve bu koşularda toplam 44 plan değişikliği uygulanmıştır:

| Senaryo | Plan değişikliği (3 koşu toplamı) | `ana_yol` planına geçiş |
|---|---:|---:|
| Normal | 7 | 4 |
| Talep artışı | 17 | 9 |
| Kapasite azalması | 20 | 10 |

Kararların 24'ü K1'de, 20'si K2'de verilmiş, K3 hiç plan değiştirmemiştir. K3, ana akışın K1 ve K2'de
düzenlenmiş hâlini aldığı için eşiklere ulaşmamıştır. Normal senaryoda kararlar az ve kısa sürelidir. Bir koşuda
(seed 3) hiç karar verilmemiştir.

![Şekil 6. Bir adaptif koşuda plan değişiklikleri](sekiller/karar_zaman_cizelgesi.png)

Şekil 6. Talep artışı senaryosu, seed 1, adaptif kontrol: kavşak başına çalışan sinyal planı (Grafana). K2 ve K1
yoğunluk başladıktan kısa süre sonra `ana_yol` planına geçmiş, yoğunluk azalınca `sabit` plana dönmüştür. K1'de
yoğunluk sırasında bir kez geri dönüp tekrar `ana_yol` planına geçilmiştir. K3 plan değiştirmemiştir.

### 7.3 Sistem performansı

Uçtan uca gecikme, bir kararın dayandığı son şerit kaydının SUMO'da üretildiği an ile kararın SUMO'da
uygulandığı an arasındaki süredir. 9 adaptif koşudaki 44 kararda ölçülmüştür:

| Aşama | Ortalama süre |
|---|---:|
| Kayıt üretimi → Spark pencere sonucu | 15.17 sn |
| Spark sonucu → karar | 0.26 sn |
| Karar → SUMO'da uygulanma | 0.18 sn |
| **Toplam (uçtan uca)** | **15.60 sn** (en az 15.41, en çok 15.61, p95 15.61) |

Gecikmenin neredeyse tamamı Spark'tan gelir. Spark bir pencerenin sonucunu ancak pencere kapanıp watermark
süresi geçtikten sonra yayınlar. Karar ve uygulama birlikte yarım saniyenin altındadır. 5 kat hızda 15.6 sn,
yaklaşık 78 simülasyon saniyesine, yani bir sinyal döngüsünden biraz daha kısa bir süreye karşılık gelir.

**İşlenen kayıt/saniye ve veri akışının sürekliliği.** Veri hattının yükü ve sürekliliği, projenin
`docker compose up` ile deneylerin yapıldığı bilgisayardan farklı ikinci bir bilgisayarda (Docker'a ayrılan bellek
7.7 GB) çalıştırılıp talep artışı
senaryosunun adaptif modda (seed 1) koşturulmasıyla ölçülmüştür. Ölçümler `analysis/pipeline_report.py` ile
ClickHouse'taki `pipeline_stats` ve `traffic_metrics` tablolarından alınmıştır.

| Gösterge | Değer |
|---|---:|
| Producer'ın gönderdiği kayıt | 54 000 (3600 sim-sn × 15 şerit) |
| Koşunun gerçek süresi | 720 sn |
| Spark'a giren veri hızı | 75.6 kayıt/sn |
| Spark'ın işleme hızı, ortalama (en düşük – en yüksek) | 696 kayıt/sn (300 – 967) |
| Veri içeren mikro-grup sayısı | 134 |
| Kavşak başına üretilen pencere | 68 |
| Ardışık pencereler arasındaki boşluk | her zaman 10 sn (eksik pencere yok) |
| Spark gecikmesi, ortalama (p95) | 15.38 sn (15.45 sn) |
| Uçtan uca gecikme, ortalama (6 karar) | 15.82 sn |

Spark'a giren veri hızı, producer'ın ürettiği hızla (15 şerit × saniyede 5 simülasyon adımı = 75 kayıt/sn) aynıdır.
Yani kayıtlar Kafka'da birikmeden işlenmiştir. Spark'ın işleme hızı, bir mikro-gruptaki kayıt sayısının o grubun
işlenme süresine bölünmesiyle bulunur ve sistemin kapasitesini gösterir. Ortalama işleme hızı gelen veri hızının
yaklaşık 9 katıdır. Bu, simülasyon hızı ya da şerit sayısı birkaç kat artırılsa bile tek konteynerdeki Spark'ın
yeterli olacağını göstermektedir.

Akışın sürekliliği pencere kayıtlarından kontrol edilmiştir. Her kavşakta pencereler 10 sn arayla kesintisiz
üretilmiştir. Tam pencerelerin hepsinde kayıt sayısı beklenen değerdedir: K1'de 300 (3 şerit × 100 simülasyon
saniyesi), K2 ve K3'te 600 (6 şerit × 100). Daha az kayıt içeren pencereler yalnızca koşunun başındaki ve sonundaki
kayan pencerelerdir. Bu pencereler koşu süresinin dışına taşar. Ölçülen gecikmeler 18 koşuluk deneydeki değerlerle
(15.17 sn ve 15.60 sn) uyumludur.

Bu ölçüm sırasında bir sorun da fark edilmiştir. İmajlar yeniden derlendiği için Spark'ın sorguyu başlatması 92 sn
sürmüş, producer ise 60 sn sonra veri göndermeye başlamıştır. Spark yalnızca kendisi başladıktan sonra gelen
kayıtları okuduğu için, koşunun ilk ~30 saniyesinin (yaklaşık 150 simülasyon saniyesi) kayıtları işlenmemiştir. Bu
dönem bozulma başlamadan önceki ısınma dönemindedir ve Tablo 1'deki trafik göstergeleri Spark'tan değil SUMO'nun
`tripinfo` çıktısından hesaplandığı için sonuçları etkilemez. 18 koşuluk deneylerde Spark koşulardan önce zaten
çalıştığından bu durum oluşmamıştır. Sorunun tekrar etmemesi için producer'ın başlangıç beklemesi 120 sn'ye
çıkarılmıştır.

## 8. Tartışma

**Adaptif kontrol ne zaman fayda sağlıyor?** En büyük iyileşme talep artışı senaryosundadır. Ana hattaki talep
sabit planın ana yola verdiği kapasiteyi aştığında, `ana_yol` planına geçmek bekleme süresini üçte bire, duruş
sayısını yarıya indirmiştir. Sabit planda kuyruk ağa yayıldığı için hedefe ulaşan araç sayısı da düşmekte, adaptif
kontrolde ise %5 artmaktadır. Kapasite azalmasında da K2'deki darboğazın önündeki kuyruk daha hızlı eridiği için
belirgin bir iyileşme vardır. Bu senaryoda toplam talep aynı kaldığı için throughput değişmemiştir.

**Normal trafikte müdahale etmiyor.** Normal senaryoda göstergeler çoğunlukla düşük ve orta seviyede kalmış,
yalnızca kısa dalgalanmalarda birkaç karar verilmiştir. Sonuçlar sabit plana çok yakındır ve hiçbir senaryoda
hiçbir gösterge kötüleşmemiştir. Hysteresis ve minimum kontrol aralığı, gereksiz plan geçişlerini sınırlamıştır.

**Sınırlamalar.**

- Karar yalnızca iki önceden tanımlı plan arasında verilir. Yan yolda yoğunluk olduğunda ona öncelik veren bir
  plan yoktur. Bu yüzden yan yolda oluşan bozulmalarda kontrolün yapabileceği sınırlıdır.
- Yalnızca K1-K3 kontrol edilir. Darboğaz kontrol edilmeyen bir kavşakta oluşursa, ilk denenen yan yol
  senaryosunda olduğu gibi, plan değişikliği etkisiz kalır.
- Kavşaklar birbirinden bağımsız karar verir. Yeşil dalga (koordinasyon) uygulanmamıştır.
- Eşikler bu ağ ve bu talep düzeyleri için veriden seçilmiştir. Başka bir ağda yeniden ayarlanmaları gerekir.
  Eşiklerin ortam değişkeni olması bunu kolaylaştırır.
- Talep sentetiktir. Gerçek sayım verisiyle doğrulanmamıştır.
- 15.6 sn'lik gecikme yaklaşık bir sinyal döngüsüdür. Daha kısa bir pencere gecikmeyi azaltır, ama döngüden
  kısa pencerelerde ölçüm kararsızlaşır (Bölüm 5.4). Gecikme ile ölçüm kararlılığı arasında bir denge vardır.

**Olası geliştirmeler.** Yan yol öncelikli üçüncü bir plan, komşu kavşakların durumunu da dikkate alan
koordineli kararlar ve eşiklerin farklı talep düzeylerinde duyarlılık analiziyle seçilmesi.

## 9. Kullanılan Araçlar, Veri Kaynakları ve Kütüphaneler

| Araç / kütüphane | Sürüm | Kullanım |
|---|---|---|
| OpenStreetMap | — | Yol geometrisi (© OpenStreetMap katkıcıları, ODbL lisansı) |
| SUMO (eclipse-sumo), TraCI, sumolib | 1.29.0 | Trafik simülasyonu, veri okuma ve sinyal kontrolü |
| Python | 3.12 | Producer, karar servisi, analiz |
| Apache Kafka | 4.3.2 | Gerçek zamanlı veri akışı |
| Apache Spark (Structured Streaming, PySpark) | 3.5.10 | Pencere tabanlı akış analizi |
| ClickHouse | 26.8 | Analitik / zaman serisi saklama |
| Grafana (+ ClickHouse eklentisi) | 13.3.3 | Gerçek zamanlı gösterge paneli |
| Docker Compose | — | Servis orkestrasyonu |
| confluent-kafka (Python) | 2.16.2 | Kafka istemcisi |
| clickhouse-connect | 1.14.0 | ClickHouse istemcisi |
| pandas, matplotlib | 3.1.2, 3.11.2 | Sonuç analizi ve grafikler |

Gerçek trafik sayım verisi kullanılmamıştır. Trafik talebi Bölüm 3.2'de anlatıldığı gibi sentetik olarak
üretilmiştir.
