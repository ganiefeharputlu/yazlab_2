# SUMO ağı ve senaryolar

Simülasyon, Kocaeli İzmit'te Doğu Kışla ve Gazi Mustafa Kemal Bulvarı çevresindeki gerçek yol ağı üzerinde çalışır.
Yol geometrisi OpenStreetMap'ten alınmış, trafik talebi ise sentetik ve tekrarlanabilir biçimde üretilmiştir.

## Klasör yapısı

| Dosya | İçerik |
|---|---|
| `map/izmit.osm.xml` | OpenStreetMap'ten indirilen ham harita |
| `map/izmit.netccfg` | OSM → SUMO ağı dönüşüm ayarları (netconvert) |
| `map/izmit.net.xml` | Üretilen SUMO ağı |
| `intersections.json` | İzlenen ve kontrol edilen kavşaklar (K1-K3) |
| `tls_plans.add.xml` | Sinyal planları: `sabit` ve `ana_yol` |
| `scenarios/*.rou.xml` | Trafik talebi (araç akışları) |
| `scenarios/kapasite_azalmasi.add.xml` | Şerit kapanması |
| `<senaryo>.sumocfg` | Her senaryonun SUMO yapılandırması |

## Harita

Alan sınırı (boylam, enlem): `29.949,40.7635,29.9595,40.7695`. Bu alan yaklaşık 900 m × 650 m büyüklüğündedir.

Ağ şu komutla yeniden üretilir:

```bash
cd sumo/map
netconvert -c izmit.netccfg
```

`izmit.netccfg` dosyasındaki önemli ayarlar:

| Ayar | Neden |
|---|---|
| `keep-edges.by-vclass passenger` | Yaya ve bisiklet yolları atılır, yalnızca araç yolları kalır |
| `keep-edges.in-geo-boundary` | Alan dışına taşan yollar kırpılır |
| `remove-edges.isolated` | Ağa bağlı olmayan kopuk yol parçaları silinir |
| `junctions.join` | Birbirine çok yakın OSM düğümleri tek kavşakta birleştirilir |
| `tls.guess-signals`, `tls.join` | Işıklı kavşaklar OSM etiketlerinden tanınır, aynı kavşağa ait ışıklar tek kontrolcüde toplanır |
| `tls.default-type static` | Varsayılan sinyal planı sabit zamanlıdır |

Ortaya çıkan ağda 160 kavşak, 356 yol parçası ve 6 sinyalize kavşak vardır. Bunlardan birbirine bağlı üç tanesi kontrol edilir.

## Kavşaklar

| Ad | Konum | SUMO sinyal kimliği |
|---|---|---|
| K1 | Bağdat Cd. / Hacı Bahattin Yatağan Sk. (Doğu Kışla) | `cluster_10760116875_2164282771` |
| K2 | Gazi Mustafa Kemal Blv. / Kavaklar Cd. | `cluster_2043023758_…_#6more` |
| K3 | Gazi Mustafa Kemal Blv. / Adnan Menderes Blv. | `cluster_1823532836_…_#4more` |

K1 ile K2 arası yaklaşık 375 m, K2 ile K3 arası yaklaşık 200 m'dir. Batıdan doğuya giden ana akış üç kavşaktan da sırayla geçer.
Bu yüzden bir kavşakta oluşan kuyruk diğerini etkiler.

## Sinyal planları (`tls_plans.add.xml`)

Her kavşak için iki plan tanımlıdır. İkisinde de döngü süresi 90 sn'dir.

| Plan | Ana yol yeşili | Yan yol yeşili | Kullanım |
|---|---|---|---|
| `sabit` | 42 sn (K1), 39 sn (K2, K3) | aynı | Sabit zamanlı kontrol; her koşu bu planla başlar |
| `ana_yol` | 60 sn (K1), 57 sn (K2, K3) | 24 sn (K1), 21 sn (K2, K3) | Yoğunlukta karar servisinin geçtiği plan |

`sabit` plan, netconvert'in ürettiği varsayılan planın aynısıdır. Dosyada **en sonda** yer almalıdır, çünkü SUMO
son yüklenen planı aktif yapar. Producer da koşu başında bütün kavşakları ayrıca `sabit` plana alır.

## Senaryolar

Akışlar `period="exp(λ)"` ile tanımlıdır. Araçlar Poisson sürecine göre rastgele aralıklarla gelir, ortalama
saatte 3600·λ araç girer. Aynı seed her zaman aynı trafiği üretir. Farklı seed'ler aynı ortalama talebin
farklı örnekleridir.

**Normal** (`normal.rou.xml`, 3600 sn), saatte yaklaşık 1500 araç:

| Akış | Güzergâh | araç/saat |
|---|---|---|
| `ana_bati_dogu` | Batıdan doğuya ana hat (K1 → K2 → K3) | 500 |
| `ana_dogu_bati` | Doğudan batıya ana hat | 400 |
| `adnan_kuzeye` | Adnan Menderes Blv.'dan kuzeye | 200 |
| `karacan_doguya` | Rafet Karacan tarafından doğuya | 150 |
| `dogu_adnan` | Doğudan Adnan Menderes Blv.'a | 150 |
| `bati_kavaklar` | Batıdan Kavaklar Cd.'ye | 100 |

**Yoğun / talep artışı** (`yogun.rou.xml`): Normal senaryonun aynısıdır, tek fark batıdan doğuya ana hattaki
akıştır. Bu akış 900–2700 sn arasında 500'den 1100 araç/saate çıkar, sonra tekrar 500'e iner. Bu durum, belirli bir
yönde ani talep artışını (örneğin iş çıkışını) temsil eder.

**Kapasite azalması** (`kapasite_azalmasi.sumocfg`): Talep normal senaryoyla aynıdır. 900–2700 sn arasında
K2'nin batı girişinde sağ şerit kapatılır (`kapasite_azalmasi.add.xml`). Bu, kaza ya da yol çalışmasını temsil
eder: araçlar tek şeride sıkışır ve K2'de kuyruk birikir.

İlk olarak "yan yoldan yüksek katılım" senaryosu denendi. Ancak tıkanma, kontrol edilmeyen başka bir sinyalde
(Demokrasi Blv.) oluştuğu için K1-K3'teki plan değişikliği bu durumu etkileyemiyordu. Bu yüzden onun yerine
kapasite azalması senaryosu seçildi.

Route dosyalarında akışlar `begin` zamanına göre sıralı olmalıdır. Sırasız akışları SUMO hata vermeden atlar.

## Elle çalıştırma

```bash
sumo-gui -c sumo/yogun.sumocfg            # arayüzle izlemek için
sumo -c sumo/normal.sumocfg --seed 2      # seed .sumocfg içindekini ezer
```

Normalde SUMO'yu producer başlatır (`producer/README.md`).

## Başka bir yol ağına uyarlama

Kodda ağa özel hiçbir bilgi yoktur. Başka bir bölge için şunlar değiştirilir:

1. **Harita:** Yeni bölgenin OSM dosyası indirilir. `izmit.netccfg` içindeki dosya adı ve alan sınırı değiştirilip
   netconvert çalıştırılır.
2. **Kavşaklar:** Kontrol edilecek sinyallerin kimlikleri (sumo-gui'de kavşağa sağ tıklanarak görülür)
   `intersections.json` dosyasına yazılır. Producer şeritleri ve yönleri (N/S/E/W) bu kimliklerden kendisi bulur.
3. **Sinyal planları:** `tls_plans.add.xml` dosyasına her kavşak için `sabit` ve `ana_yol` planları yazılır.
   Planlardaki faz `state` dizileri yeni kavşağın bağlantı sayısına uymalıdır.
4. **Senaryolar:** `scenarios/` altındaki akışların `from` ve `to` yol kimlikleri yeni ağa göre güncellenir.

Plan adları farklı olacaksa `FIXED_PROGRAM` ve `PRIORITY_PROGRAM` ortam değişkenleriyle verilebilir.
Eşikler de ortam değişkenleriyle ayarlanabilir (`controller/README.md`).
