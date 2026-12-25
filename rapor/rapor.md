# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

Yazılım Geliştirme Laboratuvarı I, Proje II

Gani Efe Harputlu (241307048) · Fatih Yardım (241307083)
Bilişim Sistemleri Mühendisliği, Teknoloji Fakültesi, Kocaeli Üniversitesi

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

*Anahtar Kelimeler* — adaptif trafik sinyal kontrolü, eşik tabanlı kontrol, gerçek zamanlı veri akışı, SUMO,
Apache Kafka, Spark Structured Streaming.

## Abstract

This study presents a prototype that monitors traffic through a real-time data stream and selects the signal plan
with threshold rules on a real road network of three connected signalized intersections in İzmit, Turkey. Lane
data read from SUMO via TraCI is published to Kafka and aggregated into intersection indicators over sliding
windows with Spark Structured Streaming; a separate decision service applies threshold rules with hysteresis and
a minimum control interval, and the selected plan is fed back into the simulation via TraCI. Three scenarios
(normal, demand surge, capacity reduction) were run with three seeds each under both fixed-time and adaptive
control. Adaptive control reduced the average waiting time by 62.2% under the demand surge and by 19.7% under
the capacity reduction, while staying close to the fixed plan in normal traffic (1.9%). The mean end-to-end
latency from data generation to the application of a decision was measured as 15.6 s.

*Index Terms* — adaptive traffic signal control, threshold-based control, real-time data streaming, SUMO,
Apache Kafka, Spark Structured Streaming.

## I. Giriş

Sabit zamanlı sinyal planları gün içindeki ortalama talebe göre bir kez ayarlanır ve bu nedenle kısa süreli ya da
bölgesel değişimlere uyum sağlayamaz. Bir yönde talep aniden arttığında veya bir şerit kapandığında, yeşil süresi
ihtiyacı karşılamayan yaklaşımlarda kuyruk birikir; kavşaklar birbirine yakınsa bu kuyruk bir sonraki kavşağa da
taşınır.

Sabit zamanlı planların döngü ve yeşil sürelerinin trafik hacimlerinden hesaplanması Webster'ın çalışmasına
dayanır [1]. Talebe anlık uyum sağlamak için ise SCOOT [2] ve SCATS [3] gibi adaptif sistemler geliştirilmiş;
bu sistemler yoldaki dedektörlerden gelen ölçümlere göre sinyal sürelerini sürekli güncellemektedir. Bu
çalışmada benzer bir uyum fikri, büyük veri araçlarıyla kurulan bir akış hattı üzerinde ve önceden tanımlı planlar
arasında eşik kurallarıyla geçiş yapılarak ele alınmıştır. Trafik SUMO [4] ile, OpenStreetMap [5] verisinden
üretilen gerçek bir yol ağı üzerinde simüle edilmiş; veri akışı Apache Kafka [6] ile taşınıp Spark Structured
Streaming [7] ile işlenmiştir.

Projede öncelikle bağlantılı kavşaklardan gelen akış verisini yakın gerçek zamanlı olarak işleyen bir veri hattı
kurulması hedeflenmiştir. Bu hattın üzerine, makine öğrenmesi kullanmadan ölçülebilir göstergelere dayanan bir
eşik kontrol mekanizması yerleştirilmiş ve mekanizma sabit zamanlı kontrolle aynı koşullar altında
karşılaştırılarak hem trafik performansına hem de sistem gecikmesine etkisi ölçülmüştür.

## II. Seçilen Gerçek Konum

Çalışma alanı Kocaeli, İzmit'te Doğu Kışla ve Gazi Mustafa Kemal Bulvarı çevresidir. Alan sınırı boylam
29.949–29.9595, enlem 40.7635–40.7695 olup yaklaşık 900 m × 650 m büyüklüğündedir. Bölge, bir ana arter
üzerinde kısa aralıklarla dizilmiş sinyalize kavşaklar içerdiği için seçilmiştir; bu arterde bir kavşakta oluşan
kuyruk diğer kavşakları doğrudan etkilemektedir.

Kontrol edilen kavşaklar batıdan doğuya şöyledir: K1, Doğu Kışla'daki Bağdat Caddesi / Hacı Bahattin Yatağan Sokak
kavşağıdır. Yaklaşık 375 m doğusunda Gazi Mustafa Kemal Bulvarı ile Kavaklar Caddesi'nin kesiştiği K2, onun da
yaklaşık 200 m doğusunda aynı bulvarın Adnan Menderes Bulvarı ile kesiştiği K3 yer alır. Batıdan doğuya giden ana
akış bu üç kavşaktan sırayla geçer.

![Şekil 1. Çalışma alanının SUMO ağı ve kontrol edilen kavşaklar](sekiller/ag_haritasi.png)

Şekil 1. SUMO ağında K1-K3 kavşakları ve aralarındaki ana arter (sumo-gui).

## III. Veri ve Senaryo Hazırlama

### A. Yol Ağı

Harita OpenStreetMap'ten [5] indirilmiş ve SUMO'nun [4] `netconvert` aracıyla simülasyon ağına dönüştürülmüştür
(`sumo/map/izmit.netccfg`). Dönüşümde yalnızca binek araç yolları tutulmuş, alan dışına taşan ve ağa bağlı
olmayan parçalar atılmıştır. Ayrıca birbirine çok yakın OSM düğümleri tek kavşakta birleştirilmiş ve sinyaller OSM
etiketlerinden tanınmıştır. Ortaya çıkan ağda 160 kavşak, 356 yol parçası ve 6 sinyalize kavşak bulunmakta olup
bunlardan birbirine bağlı üçü (K1-K3) izlenmekte ve kontrol edilmektedir.

### B. Trafik Talebi

Gerçek sayım verisi kullanılmamış, talep sentetik ve tekrarlanabilir biçimde SUMO akışlarıyla (`flow`)
üretilmiştir. Akışlar `period="exp(λ)"` ile tanımlandığından araçlar Poisson sürecine göre gelir ve ağa ortalama
saatte 3600·λ araç girer. Simülasyonun rastgelelik tohumu (seed) aynı tutulduğunda araçların giriş zamanları
birebir aynı olurken, farklı seed'ler aynı ortalama talebin farklı örneklerini üretir.

Normal senaryoda ağa saatte yaklaşık 1500 araç girer:

Tablo: Normal senaryodaki araç akışları

| Akış | Güzergâh | araç/saat |
|---|---|---|
| Ana hat, batı → doğu | K1 → K2 → K3 | 500 |
| Ana hat, doğu → batı | K3 → K2 → K1 | 400 |
| Adnan Menderes Blv. → kuzey | K3 | 200 |
| Rafet Karacan → doğu | | 150 |
| Doğu → Adnan Menderes Blv. | K3 | 150 |
| Batı → Kavaklar Cd. | K1, K2 | 100 |

### C. Senaryolar

Her senaryo 3600 simülasyon saniyesi sürer ve bozulma 900–2700 sn arasında uygulanır. Böylece her koşuda
bozulmadan önceki, bozulma sırasındaki ve sonraki dönemler birlikte görülebilmektedir.

Normal senaryoda yukarıdaki talep bozulma olmadan uygulanır ve olağan trafiği temsil eder. Talep artışı
senaryosunda (`yogun`) batıdan doğuya ana hattaki akış 900. saniyeden itibaren 500'den 1100 araç/saate çıkar ve
2700. saniyede eski düzeyine döner; bu durum iş çıkışı ya da bir etkinlik gibi belirli bir yöndeki ani talep
artışına karşılık gelir. Kapasite azalması senaryosunda ise talep normal senaryoyla aynı kalır, ancak aynı zaman
aralığında K2'nin batı girişindeki sağ şerit kapatılarak bir kaza ya da yol çalışması canlandırılır.

Başlangıçta "yan yoldan yüksek katılım" senaryosu da denenmiştir. Ancak bu senaryoda tıkanma, ağda kontrol
edilmeyen başka bir sinyalde (Demokrasi Blv.) oluşmuş ve araçlar K1-K3'e ulaşmadan beklemiştir
(ortalama giriş gecikmesi ~395 sn). K1-K3'teki plan değişikliği bu darboğazı etkileyemediği için senaryo,
kontrol edilen kavşaklarda etkisi ölçülebilen kapasite azalması senaryosuyla değiştirilmiştir.

### D. Sinyal Planları

Her kavşak için önceden tanımlı iki plan vardır (`sumo/tls_plans.add.xml`) ve ikisinde de döngü süresi 90 sn'dir.
`sabit` planda ana yol ve yan yol eşit yeşil alır (K1'de 42 sn, K2 ve K3'te 39 sn); sabit zamanlı kontrolde bu plan
kullanılır ve her koşu bu planla başlar. Ana yolda yoğunluk olduğunda seçilen `ana_yol` planında ise ana yolun
yeşili K1'de 60 sn'ye, K2 ve K3'te 57 sn'ye çıkarken yan yolun yeşili sırasıyla 24 ve 21 sn'ye iner.

`sabit` plan, netconvert'in ürettiği varsayılan planın aynısıdır. SUMO birden fazla plan yüklendiğinde son
yükleneni aktif yaptığından bu plan dosyada en sona konmuş, producer da koşu başında bütün kavşakları ayrıca bu
plana almıştır.

## IV. Yazılım Mimarisi

Sistem, her biri kendi Docker konteynerinde çalışan altı servisten oluşur. Servisler birbirini doğrudan çağırmaz;
aralarındaki bütün veri alışverişi Kafka topic'leri ve ClickHouse tabloları üzerinden yapılır. Bu sayede bir
servis durup yeniden başladığında diğerleri çalışmaya devam eder ve her katman ayrı ayrı değiştirilebilir.

![Şekil 2. Genel mimari](sekiller/mimari.png)

Şekil 2. Genel mimari. Mavi oklar analiz yolunu, turuncu oklar kontrol yolunu, gri oklar saklama ve izlemeyi gösterir.

Sistemde iki ayrı yol bulunur. Analiz yolunda (SUMO → Kafka → Spark) ham şerit verisi kavşak bazlı göstergelere
dönüştürülür; Spark burada yalnızca ölçüm yapar ve karar vermez. Kontrol yolunda ise (Spark çıktısı → karar
servisi → producer → SUMO) bu göstergelere eşik kuralları uygulanır ve seçilen plan simülasyona geri beslenir.
Proje tanımının istediği gibi analiz ve kontrol katmanları ayrı servisler olduğundan, Spark'taki pencere hesabı
değişse bile karar servisi aynı mesaj biçimini okuduğu sürece etkilenmez; eşikler değiştiğinde de Spark'a
dokunmak gerekmez.

Bir şerit kaydı sistemde şu yolu izler. Producer her simülasyon saniyesinde K1-K3'e bağlı 15 şeridin durumunu
TraCI ile okur ve her şerit için, üretildiği anın zaman damgasını (`event_time`) taşıyan bir JSON kaydını
`traffic.raw` topic'ine yazar. Spark bu topic'i sürekli okuyarak kayıtları kavşak ve zaman penceresine göre
gruplar, ortalama kuyruk, bekleme, hız ve doluluk gibi göstergeleri hesaplar. Kapanan her pencerenin özeti hem
arşiv ve görselleştirme için ClickHouse'taki `traffic_metrics` tablosuna hem de karar için `traffic.metrics`
topic'ine yazılır. Karar servisi bu topic'ten okuduğu özetlere eşik kurallarını uygular ve plan değişmesi
gerekiyorsa kararı `signal.decisions` topic'ine bırakır. Producer bu topic'i dinleyerek kararı bir sonraki
simülasyon adımında SUMO'da uygular, karar günlüğünü ve uçtan uca gecikmeyi de ClickHouse'a kaydeder. Grafana ise
ClickHouse'u 5 saniyede bir sorgulayarak kavşakların durumunu, seçili planı ve gecikmeyi gösterir.

Tablo: Servisler ve okuyup yazdıkları veriler

| Servis | Görevi | Okuduğu | Yazdığı |
|---|---|---|---|
| `producer` | SUMO'yu yürütür, şerit verisini gönderir, kararları uygular | `signal.decisions` | `traffic.raw`, `signal_decisions`, `latency_log`, `run_summary` |
| `kafka` | Servisler arası mesaj taşıma | | |
| `spark` | Pencere tabanlı gösterge hesabı | `traffic.raw` | `traffic.metrics`, `traffic_metrics`, `pipeline_stats` |
| `controller` | Eşik tabanlı plan kararı | `traffic.metrics` | `signal.decisions` |
| `clickhouse` | Gösterge, karar ve gecikme kayıtlarının saklanması | | |
| `grafana` | Gerçek zamanlı izleme paneli | ClickHouse tabloları | |

Tabloda nokta içeren adlar Kafka topic'leri, alt çizgili adlar ClickHouse tablolarıdır.

### A. Producer (SUMO → Kafka)

Producer, SUMO'yu TraCI ile adım adım yürüten Python servisidir. Her simülasyon saniyesinde K1-K3'e gelen 15
şeridin her biri için duran araç sayısı (kuyruk), araç sayısı, ortalama hız, bekleme süresi, doluluk ve kavşakta
çalışan planı içeren bir kayıt üretip `traffic.raw` topic'ine gönderir. Şeritler ve geldikleri yön (K, B, G, D)
kodda yazılı değildir; producer bunları kavşak kimliklerinden (`sumo/intersections.json`) ve şerit geometrisinden
kendisi bulur. Dolayısıyla başka bir ağa geçmek için yalnızca bu dosyanın değiştirilmesi yeterlidir.

Şerit boşken SUMO ortalama hız olarak şeridin hız sınırını döndürmektedir. Bu değer ortalamayı yapay olarak
yükselteceği için boş şeritlerde hız gönderilmez (`null`). Öte yandan Spark pencereleri gerçek saate göre açtığından
simülasyon ayarlanabilir bir hızla ilerletilir; deneylerde kullanılan 5 kat hızda gerçek 1 saniyede 5 simülasyon
saniyesi geçer ve bir saatlik koşu 12 dakika sürer.

SUMO'ya TraCI ile yalnızca bir istemci bağlanabildiği için karar servisinin kararlarını da producer uygular.
Adaptif modda producer `signal.decisions` topic'ini dinler, kendi koşusuna ait kararı bir sonraki simülasyon
adımında `setProgram` ile uygular ve ClickHouse'a karar günlüğü (`signal_decisions`) ile gecikme kaydı
(`latency_log`) yazar. Böylece analiz (Spark), karar (karar servisi) ve uygulama (producer) ayrı servislerde kalır.

### B. Kafka

Kafka [6], servisler arasındaki bütün mesajları taşır. Tek düğümlü olarak KRaft modunda çalıştığı için ayrı bir
ZooKeeper servisine gerek yoktur. Konteyner içindeki servisler `kafka:9092`, bilgisayardan bağlanan araçlar
(örneğin hata ayıklama betikleri) ise `localhost:9094` adresini kullanır; bunun için iki ayrı dinleyici (listener)
tanımlanmıştır.

Topic'ler, sistem açılırken tek seferlik çalışan `kafka-init` servisi tarafından oluşturulur. Kafka'nın otomatik
topic oluşturma özelliği kapatılmıştır, çünkü açık bırakıldığında yanlış yazılmış bir topic adı fark edilmeden yeni
bir topic açabilir; kapalıyken ise hata hemen görülür.

Tablo: Kafka topic'leri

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

Her mesaj koşu kimliğini (`run_id`) taşıdığından art arda yapılan koşuların verisi birbirine karışmaz: karar
servisi her koşu ve kavşak için ayrı bir durum tutar, producer da yalnızca kendi koşusuna ait kararları uygular.
Topic'lerin her biri tek bölümlü (partition) tutulmuştur; veri hızı saniyede yüz kaydın altında olduğundan tek
bölüm yeterlidir ve mesajların sırası da bu sayede korunur.

### C. Spark Structured Streaming

Spark Structured Streaming [7] işi, `traffic.raw` topic'indeki ham şerit kayıtlarını kavşak bazlı göstergelere
dönüştürür. PySpark ile
yazılmış olup Spark 3.5.10 üzerinde, tek konteynerde iki çekirdek kullanan yerel modda (`local[2]`) çalışır.
Kafka'dan okuma için Spark'ın resmi Kafka bağlayıcısı (`spark-sql-kafka-0-10`) kullanılmıştır.

Kafka'dan gelen her mesajın JSON içeriği önce sabit bir şemaya göre sütunlara açılır ve kavşak kimliği ya da zaman
damgası olmayan bozuk kayıtlar atılır. Pencereler, mesajın Kafka'ya ulaştığı ana göre değil producer'ın kaydı
ürettiği ana (`event_time`) göre açılır; böylece Kafka'da kısa bir gecikme olsa bile kayıt doğru pencereye düşer.
Kayıtlar 20 saniyelik ve 10 saniyede bir kayan pencerelerde (sliding window) toplanır. Gruplama anahtarı
`run_id, scenario, mode, seed, intersection_id` olduğu için her koşunun her kavşağı ayrı hesaplanır.

Spark, bir pencere kapandıktan sonra geç gelebilecek kayıtlar için 5 saniye daha bekler (watermark). Bu süre
dolduğunda pencere kesinleşir ve sonucu `append` çıktı modunda yalnızca bir kez yazılır; dolayısıyla aynı pencere
için ClickHouse'a birden fazla satır yazılmaz, watermark'tan sonra gelen kayıtlar ise dikkate alınmaz. Her
mikro-grupta (5 sn'de bir) kesinleşen pencereler `foreachBatch` ile hem ClickHouse'taki `traffic_metrics`
tablosuna hem de karar servisi için `traffic.metrics` topic'ine yazılır. Spark'ın ilerleme durumu bir kontrol
noktası (checkpoint) dizininde tutulduğundan iş yeniden başladığında Kafka'da kaldığı yerden devam eder.

Her kavşak ve her pencere için hesaplanan göstergeler şunlardır:

Tablo: Spark'ın her kavşak ve pencere için hesapladığı göstergeler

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

Ortalamalar kavşağın şeritleri ve penceredeki saniyeler üzerinden birlikte alınır. Bir kavşağın bütün şeritleri
bir pencere boyunca boş kalırsa ortalama hız tanımsız olur ve `NULL` olarak saklanır. Bu değerin 0 yazılmamasının
nedeni, 0 hızın "trafik tamamen durdu" anlamına gelmesi ve gerçekte olanın tam tersini göstermesidir.

Pencere uzunluğunun neden 20 sn seçildiği Bölüm V-D'de açıklanmıştır. Kayma süresi (10 sn) ise kararın ne sıklıkla
güncellendiğini belirler, yani her kavşak için 10 saniyede bir yeni gösterge üretilir. Bir pencerenin sonucunun en
erken ne zaman yayınlanabileceğini watermark ve pencere uzunluğu belirler: pencerenin son kaydı pencere bitimine
yakın üretilir ve sonuç, pencere bitiminden sonra watermark süresi (5 sn) dolunca kesinleşir. Spark watermark'ı
bir mikro-grubun sonunda güncellediği için kesinleşen pencere ancak bir sonraki mikro-grupta yazılır; mikro-gruplar
5 sn'de bir tetiklendiğinden bu da 5-10 sn'lik ek bir bekleme anlamına gelir. Bölüm VII-C'de ölçülen yaklaşık 15
sn'lik Spark gecikmesi bu bekleme sürelerinin toplamıdır. Bütün süreler ortam değişkenleriyle (`WINDOW_DURATION`,
`SLIDE_DURATION`, `WATERMARK`) değiştirilebilir.

### D. Karar Servisi

Karar servisi, Spark'ın kavşak bazlı pencere özetlerini `traffic.metrics` topic'inden okuyan bağımsız bir Python
servisidir. Eşik kurallarını uygular ve plan değişikliği gerekiyorsa kararı `signal.decisions` topic'ine yazar.
Her karar kavşağı, eski ve yeni planı, yoğunluk seviyesini, gerekçeyi ve zaman damgalarını içerir. Kurallar
Bölüm V'te anlatılmıştır; eşiklerin tamamı ortam değişkenleriyle değiştirilebilir ve kod içinde sabit değildir.

### E. ClickHouse ve Grafana

ClickHouse sütun tabanlı bir analitik veritabanıdır ve zaman damgalı çok sayıda satırın hızla eklenmesine ve zaman
aralığına göre özetlenmesine uygun olduğu için seçilmiştir. Tablolar ClickHouse ilk kez başladığında
`clickhouse/init.sql` dosyasıyla otomatik oluşturulur, veriler ise bir Docker volume'ünde kalıcı tutulur.

Tablo: ClickHouse tabloları

| Tablo | Yazan | İçerik |
|---|---|---|
| `traffic_metrics` | Spark | Her kavşağın her penceredeki göstergeleri (Bölüm IV-C) |
| `signal_decisions` | producer | Her plan değişikliği: karar ve uygulama anı, eski/yeni plan, seviye, gerekçe |
| `latency_log` | producer | Her karar için üretim, Spark, karar ve uygulama zamanları ile uçtan uca gecikme |
| `pipeline_stats` | Spark | Her mikro-grupta işlenen kayıt sayısı ve saniyede işlenen kayıt |
| `run_summary` | producer | Koşu sonunda SUMO `tripinfo` çıktısından hesaplanan özet göstergeler |

Tabloların hepsi `MergeTree` motorunu kullanır ve önce koşu kimliğine (`run_id`), sonra kavşağa ve zamana göre
sıralanır. Grafana'nın ve analiz betiklerinin sorguları her zaman tek bir koşu ve zaman aralığı için yapıldığından,
bu sıralama sayesinde sorgular yalnızca ilgili bölümü okur. Kavşak, senaryo ve mod gibi az sayıda farklı değer
alan sütunlar ise tekrar eden metinleri sözlükle saklayarak yer kazandıran `LowCardinality` tipindedir.

Grafana paneli ClickHouse'a resmi ClickHouse eklentisiyle bağlanır. Veri kaynağı ve pano dosyalardan otomatik
yüklendiği (provisioning) için sistem açıldığında `http://localhost:3000` adresinde elle hiçbir ayar yapmadan
hazırdır. Pano 5 saniyede bir yenilenir ve izlenecek koşu üstteki listeden seçilir. Panonun üst kısmında her
kavşağın son penceredeki kuyruğu renkli göstergelerle ve her kavşakta o an çalışan plan bir tabloyla verilir.
Ortada `traffic_metrics` tablosundan beslenen dört zaman serisi paneli kavşak başına kuyruk, bekleme, hız ve
doluluğu gösterir. Alt kısımda ise her kavşakta devredeki planın zamana göre değişimini gösteren kontrol
değişiklikleri zaman çizelgesi, ortalama uçtan uca gecikme, Spark işleme gecikmesi, Spark'ın saniyede işlediği kayıt
sayısı ve son 20 plan değişikliğini gerekçeleriyle listeleyen karar günlüğü yer alır.

Paneldeki kuyruk renkleri (yeşil, turuncu, kırmızı) yalnızca görseldir; plan değişikliğini tetikleyen eşikler karar
servisinde tanımlıdır. Bu şekilde izleme katmanı da kontrol katmanından ayrı tutulmuştur.

![Şekil 3. Grafana paneli](sekiller/grafana_pano.jpg)

Şekil 3. Talep artışı senaryosunun adaptif koşusunda (seed 1) Grafana paneli. Üstte kavşakların anlık kuyruğu ve
seçili plan, ortada kavşak başına kuyruk, bekleme, hız ve doluluk, altta plan değişikliği zaman çizelgesi, gecikme,
işlenen kayıt/saniye ve karar günlüğü görülmektedir.

### F. Docker Compose

Kafka, ClickHouse, Grafana, Spark, karar servisi ve producer tek bir `docker compose up -d` komutuyla başlatılır.
Producer imajında SUMO 1.29.0 pip paketi olarak kurulu olduğundan bilgisayara ayrıca SUMO kurmak gerekmez. Topic
adları, adresler, pencere süreleri, eşikler ve senaryo gibi bütün ayarlar ortam değişkenleriyle verilir ve
`.env` dosyasından okunur. Dosya yoksa `docker-compose.yml` içindeki varsayılanlar kullanılır; bu varsayılanlar
deneylerdeki değerlerle aynı olduğu için projeyi yeni indiren biri hiçbir ayar yapmadan deney koşullarını elde
eder. Örnek değerler açıklamalarıyla birlikte `.env.example` dosyasında verilmiştir.

Servislerin hazır olmadan birbirine bağlanmaya çalışmaması için `depends_on` koşulları ve sağlık kontrolleri
(healthcheck) kullanılmıştır. Kafka'nın sağlığı API isteğine yanıt verip vermediğinden, ClickHouse'unki `/ping`,
Grafana'nınki `/api/health` adresinden anlaşılır. Topic'leri oluşturan `kafka-init` Kafka sağlıklı olunca çalışıp
kapanır, Grafana ise ClickHouse'un sağlıklı olmasını bekler. Spark `kafka-init` başarıyla bitip ClickHouse
sağlıklı olduğunda, karar servisi de `kafka-init` bittiğinde başlar. Producer bunların hepsine ek olarak Spark ve
karar servisinin başlamış olmasını bekler.

Spark'ın Kafka bağlayıcısını yükleyip ilk sorguyu başlatması ilk açılışta 90 sn'ye kadar sürebilmektedir. Spark
yalnızca kendisi başladıktan sonra gelen kayıtları okuduğu için (`startingOffsets=latest`) producer başladıktan
sonra 120 sn bekler (`START_DELAY_S`); böylece simülasyonun ilk saniyelerinin verisi kaybolmaz (Bölüm VII-C).

Spark bir hatayla durursa Docker onu yeniden başlatır (`restart: on-failure`) ve iş kontrol noktasından devam eder.
Karar servisi, Kafka, ClickHouse ve Grafana da beklenmedik bir şekilde kapanırlarsa kendiliğinden yeniden başlatılır
(`unless-stopped`). Bu ayar, örneğin bilgisayar yeniden açıldığında Spark'ın Kafka'dan önce kalkıp hata vermesi gibi
durumlarda sistemin elle müdahale gerektirmeden toparlanmasını sağlar. Producer ise bir koşu yapıp kapanan bir
servistir (`restart: "no"`) ve varsayılan olarak talep artışı senaryosunu adaptif modda koşar. Başka bir koşu şu
komutla başlatılabilir:

```
docker compose run --rm -e SCENARIO=normal -e CONTROL_MODE=fixed -e SEED=2 producer
```

Servisler kendi aralarında Docker'ın oluşturduğu iç ağ üzerinden servis adlarıyla (`kafka:9092`,
`clickhouse:8123`) haberleşir ve dışarıya yalnızca kullanıcının erişmesi gereken portlar açılmıştır: Grafana
`localhost:3000`, ClickHouse'un HTTP arayüzü `localhost:8123` ve Kafka `localhost:9094`. Grafana ve ClickHouse
verileri `grafana_data` ve `clickhouse_data` volume'lerinde, Spark'ın indirdiği Kafka bağlayıcısı `spark_ivy`
volume'ünde kalıcı tutulur. Kafka mesajları geçici olduğundan onun için volume tanımlanmamış, producer'ın koşu
özetleri ise `results/compose/` klasörüne yazılmıştır.

## V. Eşik (Threshold) Mantığı

### A. Yoğunluk Seviyeleri

Her pencerede her kavşağın yoğunluk seviyesi iki göstergeye göre belirlenir: penceredeki en uzun şerit kuyruğu
(`max_queue_length`) ve şerit başına ortalama bekleme süresi (`avg_wait_time`). En uzun kuyruk 8 aracı ya da
ortalama bekleme 40 sn'yi bulduğunda seviye yüksek kabul edilir. Seviyenin düşük sayılması için ise iki koşulun
birlikte sağlanması, yani kuyruğun 5 aracı ve beklemenin 20 sn'yi aşmaması gerekir. Bu iki durumun arasında kalan
pencereler orta seviyededir.

Kuyruk için ortalama yerine en uzun şeridin kullanılmasının nedeni, bir kavşakta tek bir yaklaşım tıkandığında boş
şeritlerin ortalamayı düşürerek tıkanıklığı gizlemesidir.

### B. Karar Kuralları

Bir kavşakta arka arkaya 2 pencere yüksek seviyede kaldığında `ana_yol` planına geçilir, arka arkaya 10 pencere
düşük seviyede kaldığında ise `sabit` plana dönülür. Plan değiştikten sonra en az 6 pencere boyunca yeni karar
verilmez (minimum kontrol aralığı), trafik orta seviyedeyse de mevcut plan korunur.

Plana geçiş ve plandan dönüş için farklı eşikler kullanılması (hysteresis) bilinçli bir tercihtir: geçişin hızlı,
dönüşün yavaş olması sayesinde yoğunluk bir an düşüp tekrar yükseldiğinde plan sürekli değişip durmaz. Minimum
kontrol aralığı da yeni planın etkisini gösterebilmesi için zaman tanır.

### C. Eşiklerin Belirlenmesi

Eşikler, sabit planla koşturulan üç senaryonun (3 seed) pencere bazlı kuyruk ve bekleme dağılımlarından
seçilmiştir. Normal senaryoda en uzun kuyruk pencerelerin %90'ında 6 aracın, bekleme ise 35 sn'nin altında
kalırken, yoğunluk dönemlerinde K2'de kuyruk 8-12 araca, K1'de bekleme 44 sn ve üstüne çıkmıştır. Eşikler bu iki
durumu birbirinden ayıracak biçimde belirlenmiştir.

### D. Pencere Uzunluğu

Spark penceresinin en az bir sinyal döngüsünü (90 sn) kapsaması gerekir. Daha kısa bir pencere bazen döngünün
kırmızı, bazen yeşil kısmına denk geldiğinden bekleme değeri pencereden pencereye zıplar ve "ardışık yüksek pencere"
şartı oluşmaz. Nitekim ilk denemelerde kullanılan 10 sn'lik pencerede (5 kat hızda 50 simülasyon saniyesi) K1 hiç
tetiklenmemiştir. Bu nedenle 20 sn'lik pencere ve 10 sn'lik kayma seçilmiştir; her pencere 100 simülasyon
saniyesini kapsar ve 10 sn'de bir (50 simülasyon saniyesi) güncellenir.

## VI. Deneysel Tasarım

Deneyler üç senaryo (normal, talep artışı, kapasite azalması), iki kontrol yaklaşımı (sabit zamanlı ve eşik tabanlı
adaptif) ve üç seed (1, 2, 3) ile yürütülmüş, böylece her biri 3600 simülasyon saniyesi süren toplam 18 koşu
yapılmıştır. Karşılaştırmanın adil olması için iki kontrol yaklaşımında ağ, route dosyaları, simülasyon süresi,
seed ve başlangıç planı aynı tutulmuştur. Aynı seed aynı araç girişlerini ürettiğinden her senaryoda sabit ve
adaptif koşular birebir aynı trafik talebiyle karşılaştırılmıştır. Sonuçlar seed'ler üzerinden ortalama ve standart
sapma olarak verilmiş, yüzde iyileşme ise her seed için ayrı hesaplanıp ortalanmıştır (eşleştirilmiş karşılaştırma).

Sabit zamanlı koşularda kontrol olmadığı için veri hattına ihtiyaç duyulmamış ve bu koşular simülasyonu beklemeden
yürütmüştür. SUMO'nun ilerleyişi gerçek saatten bağımsız olduğundan bu durum sonucu değiştirmez; nitekim karar
servisinin hiç plan değiştirmediği bir adaptif koşu (normal, seed 3) sabit koşuyla birebir aynı sonucu vermiştir.

Göstergeler, SUMO'nun her araç için yolculuk sonunda yazdığı `tripinfo` çıktısından hesaplanmıştır. Bekleme süresi
bir aracın hızının 0.1 m/sn'nin altında kaldığı toplam süredir; seyahat süresi aracın ağa girişi ile çıkışı arasında
geçen süreyi, duruş sayısı ise aracın kaç kez durduğunu gösterir. Ortalama hız her araç için yol uzunluğunun
seyahat süresine bölünmesiyle bulunur. Throughput koşu boyunca hedefine ulaşan araç sayısıdır ve koşular bir saat
sürdüğü için doğrudan araç/saat olarak okunabilir. Kuyruk uzunluğu ise K1-K3 şeritlerinde duran araç sayısının
şeritler ve saniyeler üzerinden ortalamasıdır. Bu gösterge boş şeritleri de içerdiğinden küçük değerler alır
(0.6–0.9 araç); bu yüzden mutlak değerinden çok iki kontrol yaklaşımı arasındaki fark anlamlıdır.

## VII. Deney Sonuçları

### A. Trafik Performansı

Tablo VI–VIII'de değerler üç seed üzerinden ortalama ± standart sapma olarak verilmiştir. İyileşme sütunu adaptif
kontrolün sabit zamanlıya göre yüzde farkını gösterir ve pozitif değer daha iyi demektir.

Tablo: Trafik performansı: normal senaryo

| Gösterge | Sabit zamanlı | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Bekleme süresi (sn) | 27.57 ± 0.91 | 27.04 ± 0.46 | +1.9 ± 1.7 |
| Kuyruk uzunluğu (araç) | 0.61 ± 0.01 | 0.60 ± 0.02 | +2.5 ± 2.1 |
| Seyahat süresi (sn) | 120.57 ± 2.35 | 119.90 ± 1.81 | +0.6 ± 0.5 |
| Throughput (araç/saat) | 1430 ± 38 | 1431 ± 38 | +0.0 ± 0.0 |
| Ortalama hız (m/sn) | 12.54 ± 0.16 | 12.59 ± 0.14 | +0.4 ± 0.4 |
| Duruş sayısı | 1.07 ± 0.03 | 1.06 ± 0.03 | +1.0 ± 2.3 |

Tablo: Trafik performansı: talep artışı

| Gösterge | Sabit zamanlı | Adaptif | İyileşme (%) |
|---|---:|---:|---:|
| Bekleme süresi (sn) | 86.98 ± 3.71 | 32.90 ± 4.93 | +62.2 ± 4.6 |
| Kuyruk uzunluğu (araç) | 0.91 ± 0.04 | 0.70 ± 0.09 | +22.9 ± 9.6 |
| Seyahat süresi (sn) | 210.42 ± 3.79 | 135.83 ± 8.71 | +35.4 ± 3.1 |
| Throughput (araç/saat) | 1660 ± 42 | 1744 ± 48 | +5.1 ± 2.3 |
| Ortalama hız (m/sn) | 10.12 ± 0.21 | 11.74 ± 0.33 | +16.0 ± 3.3 |
| Duruş sayısı | 3.05 ± 0.03 | 1.48 ± 0.20 | +51.3 ± 7.1 |

Tablo: Trafik performansı: kapasite azalması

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

### B. Kontrol Kararları

18 koşunun 9'u adaptif olup bu koşularda toplam 44 plan değişikliği uygulanmıştır. Değişikliklerin 7'si normal,
17'si talep artışı, 20'si kapasite azalması senaryosunun üç koşusunda gerçekleşmiş; bunların sırasıyla 4'ü, 9'u ve
10'u `ana_yol` planına geçiş, geri kalanı ise `sabit` plana dönüş kararıdır. Kararların 24'ü K1'de, 20'si K2'de verilmiş, K3
ise hiç plan değiştirmemiştir. Ana akış K3'e K1 ve K2'de düzenlenmiş olarak geldiği için bu kavşakta göstergeler
eşiklerin altında kalmıştır. Normal senaryoda kararlar az ve kısa süreli olmuş, seed 3 koşusunda ise hiç karar verilmemiştir.

![Şekil 6. Bir adaptif koşuda plan değişiklikleri](sekiller/karar_zaman_cizelgesi.png)

Şekil 6. Talep artışı senaryosu, seed 1, adaptif kontrol: kavşak başına çalışan sinyal planı (Grafana). K2 ve K1
yoğunluk başladıktan kısa süre sonra `ana_yol` planına geçmiş, yoğunluk azalınca `sabit` plana dönmüştür. K1'de
yoğunluk sırasında bir kez geri dönüp tekrar `ana_yol` planına geçilmiştir. K3 plan değiştirmemiştir.

### C. Sistem Performansı

Uçtan uca gecikme, bir kararın dayandığı son şerit kaydının SUMO'da üretildiği an ile kararın SUMO'da
uygulandığı an arasındaki süre olarak tanımlanmış ve 9 adaptif koşudaki 44 kararda ölçülmüştür:

Tablo: Uçtan uca gecikmenin aşamaları

| Aşama | Ortalama süre |
|---|---:|
| Kayıt üretimi → Spark pencere sonucu | 15.17 sn |
| Spark sonucu → karar | 0.26 sn |
| Karar → SUMO'da uygulanma | 0.18 sn |
| **Toplam (uçtan uca)** | **15.60 sn** (en az 15.41, en çok 15.61, p95 15.61) |

Gecikmenin neredeyse tamamı Spark'tan kaynaklanmaktadır, çünkü Spark bir pencerenin sonucunu ancak pencere kapanıp
watermark süresi geçtikten sonra yayınlar. Karar ve uygulama ise birlikte yarım saniyenin altında kalmıştır.
5 kat hızda 15.6 sn yaklaşık 78 simülasyon saniyesine, yani bir sinyal döngüsünden biraz daha kısa bir süreye
karşılık gelir.

Veri hattının yükü ve sürekliliği, projenin `docker compose up` ile deneylerin yapıldığı bilgisayardan farklı
ikinci bir bilgisayarda (Docker'a ayrılan bellek 7.7 GB) çalıştırılıp talep artışı senaryosunun adaptif modda
(seed 1) koşturulmasıyla ayrıca ölçülmüştür. Ölçümler `analysis/pipeline_report.py` ile ClickHouse'taki
`pipeline_stats` ve `traffic_metrics` tablolarından alınmıştır.

Tablo: Veri hattı yükü ve sürekliliği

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

Spark'a giren veri hızı, producer'ın ürettiği hızla (15 şerit × saniyede 5 simülasyon adımı = 75 kayıt/sn) aynıdır;
yani kayıtlar Kafka'da birikmeden işlenmiştir. Spark'ın işleme hızı bir mikro-gruptaki kayıt sayısının o grubun
işlenme süresine bölünmesiyle bulunur ve sistemin kapasitesini gösterir. Ortalama işleme hızının gelen veri hızının
yaklaşık 9 katı olması, simülasyon hızı ya da şerit sayısı birkaç kat artırılsa bile tek konteynerdeki Spark'ın
yeterli olacağını göstermektedir.

Akışın sürekliliği pencere kayıtlarından kontrol edilmiştir. Her kavşakta pencereler 10 sn arayla kesintisiz
üretilmiş ve tam pencerelerin hepsinde kayıt sayısı beklenen değerde çıkmıştır: K1'de 300 (3 şerit × 100
simülasyon saniyesi), K2 ve K3'te 600 (6 şerit × 100). Daha az kayıt içeren pencereler yalnızca koşunun başında ve
sonunda, koşu süresinin dışına taşan kayan pencerelerdir. Ölçülen gecikmeler de 18 koşuluk deneydeki değerlerle
(15.17 sn ve 15.60 sn) uyumludur.

Bu ölçüm sırasında bir sorun da fark edilmiştir. İmajlar yeniden derlendiği için Spark'ın sorguyu başlatması 92 sn
sürmüş, producer ise 60 sn sonra veri göndermeye başlamıştır. Spark yalnızca kendisi başladıktan sonra gelen
kayıtları okuduğu için, koşunun ilk ~30 saniyesinin (yaklaşık 150 simülasyon saniyesi) kayıtları işlenmemiştir. Bu
dönem bozulma başlamadan önceki ısınma dönemindedir ve Tablo VI–VIII'deki trafik göstergeleri Spark'tan değil SUMO'nun
`tripinfo` çıktısından hesaplandığı için sonuçları etkilemez. 18 koşuluk deneylerde Spark koşulardan önce zaten
çalıştığından bu durum oluşmamıştır. Sorunun tekrar etmemesi için producer'ın başlangıç beklemesi 120 sn'ye
çıkarılmıştır.

## VIII. Tartışma

### A. Adaptif Kontrolün Etkisi

En büyük iyileşme talep artışı senaryosunda elde edilmiştir. Ana hattaki talep sabit planın ana yola ayırdığı
kapasiteyi aştığında `ana_yol` planına geçilmesi, bekleme süresini yaklaşık üçte bire, duruş sayısını ise yarıya
indirmiştir. Sabit planda kuyruk ağa yayıldığından hedefine ulaşan araç sayısı da düşük kalırken adaptif kontrolde
bu sayı %5 artmıştır. Kapasite azalmasında da K2'deki darboğazın önünde biriken kuyruk daha hızlı eridiği için
belirgin bir iyileşme görülmüş, ancak bu senaryoda toplam talep değişmediğinden throughput aynı kalmıştır.

Normal senaryoda ise göstergeler çoğunlukla düşük ve orta seviyede seyretmiş, yalnızca kısa dalgalanmalarda birkaç
karar verilmiştir. Hysteresis ve minimum kontrol aralığı gereksiz plan geçişlerini sınırladığından sonuçlar sabit
plana çok yakın çıkmış ve hiçbir senaryoda hiçbir gösterge sabit zamanlı kontrolün gerisine düşmemiştir.

### B. Sınırlamalar ve Olası Geliştirmeler

Sistemin en belirgin sınırlaması kararın yalnızca iki önceden tanımlı plan arasında verilmesidir. Yan yola
öncelik veren bir plan bulunmadığından, yan yolda oluşan bozulmalarda kontrolün yapabileceği sınırlı kalmaktadır.
Benzer şekilde yalnızca K1-K3 kontrol edildiği için darboğaz kontrol edilmeyen bir kavşakta oluştuğunda, ilk
denenen yan yol senaryosunda görüldüğü gibi plan değişikliği etkisiz kalır. Kavşaklar birbirinden bağımsız karar
verdiğinden yeşil dalga gibi bir koordinasyon da uygulanmamıştır.

Eşikler bu ağ ve bu talep düzeyleri için veriden seçilmiştir; başka bir ağda yeniden ayarlanmaları gerekecektir,
ancak ortam değişkeni olarak tanımlanmış olmaları bu işi kolaylaştırmaktadır. Talebin sentetik olması ve gerçek
sayım verisiyle doğrulanmamış olması da sonuçların genellenmesini sınırlar. Son olarak 15.6 sn'lik gecikme
yaklaşık bir sinyal döngüsüne karşılık gelmektedir. Daha kısa bir pencere bu gecikmeyi azaltabilir; fakat döngüden
kısa pencerelerde ölçümün kararsızlaştığı Bölüm V-D'de görülmüştür. Dolayısıyla gecikme ile ölçüm kararlılığı
arasında bir denge gözetilmesi gerekir.

Bu sınırlamalar gelecekteki çalışmalar için de yön göstermektedir. Yan yol öncelikli üçüncü bir planın eklenmesi,
komşu kavşakların durumunu da dikkate alan koordineli kararlar ve eşiklerin farklı talep düzeylerinde yapılacak bir
duyarlılık analiziyle seçilmesi, sistemin farklı yoğunluk ve arıza durumlarında da etkili çalışmasını
sağlayabilir.

## IX. Sonuç

Bu çalışmada İzmit'teki üç bağlantılı sinyalize kavşak için SUMO, Kafka, Spark Structured Streaming, ClickHouse ve
Grafana'yı tek bir Docker Compose ortamında bir araya getiren, eşik tabanlı bir adaptif sinyal kontrol prototipi
geliştirilmiştir. Analiz, karar ve uygulama katmanlarının ayrı servislerde tutulduğu sistem, tek bir komutla başka
bir bilgisayarda da çalıştırılabilmektedir. Aynı trafik talebi altında yapılan 18 koşuluk karşılaştırmada adaptif
kontrol, yoğunluk ve bozulma senaryolarında ortalama bekleme süresini %20 ile %62 arasında azaltmış, normal
trafikte ise gereksiz müdahalede bulunmadan sabit zamanlı kontrolle aynı düzeyde kalmıştır. Uçtan uca gecikmenin
yaklaşık 15.6 sn olduğu ve bunun büyük kısmının pencere tabanlı hesaplamadan kaynaklandığı görülmüştür. Sonuçlar,
makine öğrenmesi kullanılmadan da basit ve açıklanabilir eşik kurallarıyla, gerçek zamanlı veri akışı üzerinden
anlamlı bir trafik iyileşmesi sağlanabildiğini göstermektedir.

## Ek: Kullanılan Araçlar, Veri Kaynakları ve Kütüphaneler

Tablo: Kullanılan araçlar ve kütüphaneler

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

Gerçek trafik sayım verisi kullanılmamış, trafik talebi Bölüm III-B'de anlatıldığı gibi sentetik olarak üretilmiştir.

## Kaynaklar

[1] F. V. Webster, "Traffic Signal Settings," *Road Research Technical Paper No. 39*, Road Research Laboratory,
Londra, 1958.

[2] P. B. Hunt, D. I. Robertson, R. D. Bretherton ve R. I. Winton, "SCOOT - a traffic responsive method of
coordinating signals," *TRRL Laboratory Report 1014*, Transport and Road Research Laboratory, Crowthorne, 1981.

[3] A. G. Sims ve K. W. Dobinson, "The Sydney coordinated adaptive traffic (SCAT) system philosophy and benefits,"
*IEEE Transactions on Vehicular Technology*, cilt 29, sayı 2, s. 130–137, 1980.

[4] P. A. Lopez, M. Behrisch, L. Bieker-Walz, J. Erdmann, Y.-P. Flötteröd, R. Hilbrich, L. Lücken, J. Rummel,
P. Wagner ve E. Wießner, "Microscopic Traffic Simulation using SUMO," *21st IEEE International Conference on
Intelligent Transportation Systems (ITSC)*, Maui, ABD, 2018, s. 2575–2582.

[5] OpenStreetMap katkıcıları, "OpenStreetMap," https://www.openstreetmap.org (ODbL lisansı).

[6] J. Kreps, N. Narkhede ve J. Rao, "Kafka: a Distributed Messaging System for Log Processing," *Proceedings of the
NetDB Workshop*, Atina, Yunanistan, 2011.

[7] M. Armbrust, T. Das, J. Torres, B. Yavuz, S. Zhu, R. Xin, A. Ghodsi, I. Stoica ve M. Zaharia, "Structured
Streaming: A Declarative API for Real-Time Applications in Apache Spark," *Proceedings of the 2018 International
Conference on Management of Data (SIGMOD)*, Houston, ABD, 2018, s. 601–613.
