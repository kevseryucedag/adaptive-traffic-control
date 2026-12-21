# Adaptif Trafik Sinyal Kontrolü — Final Raporu (taslak)

> **Şablon.** Proje dokümanı Bölüm 9'daki zorunlu bölümler ve görev planındaki (Plan §5) yazar dağılımıyla hazırlanmıştır.
> Her bölümün altındaki maddeler yazılacakların hatırlatıcısıdır; yazılınca silinir. Teslim: PDF, 25 Aralık 2026.
> Sonuçlar yalnızca ekran görüntüsü olarak verilmez; sabit ve adaptif kontrolü karşılaştıran tablo ve grafiklerle desteklenir.
> Repo dosyalarında isim/numara yoktur; kapak bilgileri PDF'e ayrıca eklenir.

| # | Bölüm | Yazar | Kontrol eden |
|---|---|---|---|
| 1 | Problem tanımı ve amaç | A | B |
| 2 | Seçilen gerçek konum | A | B |
| 3 | Veri / senaryo hazırlama süreci | A | B |
| 4 | Yazılım mimarisi ve veri akışı | B (çizim ortak) | A |
| 5 | Eşik (threshold) mantığı | A | B |
| 6 | Deneysel tasarım | B | A |
| 7 | Sonuçlar | B | A |
| 8 | Tartışma | Ortak | Ortak |
| 9 | Kullanılan harita, veri kaynağı ve üçüncü taraf kütüphaneler | B | A |
| Ek | MARL karşılaştırması (ek puan) | A (MAPPO) + B (QMIX, MADDPG) | Karşılıklı |

---

## Özet

Bu çalışmada, sabit zamanlı sinyal planlarının kısa süreli talep değişimlerine uyum sağlayamaması sorununa yönelik,
makine öğrenmesi kullanmayan eşik tabanlı bir adaptif trafik sinyal kontrol sistemi geliştirilmiştir. İnegöl'de (Bursa)
ardışık üç sinyalize kavşaktan oluşan bir koridor OpenStreetMap verisinden SUMO ağına dönüştürülmüştür. Sistemde SUMO'dan
TraCI ile okunan dedektör verisi Kafka'ya aktarılır, Spark Structured Streaming ile 30 sn'lik pencerelerde kuyruk, bekleme,
hız ve doluluk göstergeleri hesaplanır ve her kavşak için düşük / orta / yüksek yoğunluk düzeyi belirlenir. Ayrı bir karar
servisi, ardışık pencere, histerezis ve minimum kontrol aralığı kurallarıyla alternatif sinyal planlarından birini seçer;
komut simülasyonda sinyal döngüsü sonunda uygulanır. Sonuçlar ClickHouse'ta saklanır ve Grafana'da izlenir. Normal trafik,
ana aks ani talep artışı ve yan yol katılımı senaryoları, sabit ve adaptif kontrolle üçer seed ile toplam 18 koşuda
karşılaştırılmıştır. Adaptif kontrol yoğun senaryolarda toplam gecikmeyi %18,1 ve %21,6, ortalama beklemeyi %15,5 ve %25,8
azaltmış; normal trafikte fark %2'nin altında kalmıştır. Analiz katmanı gecikmesi yaklaşık 2,5 sn, ölçümden kararın
uygulanmasına kadar geçen uçtan uca gecikmenin medyanı 11,5 sn'dir; 712.602 kaydın hiçbiri kaybolmamıştır.

## 1. Problem tanımı ve amaç

Kentsel trafik sinyallerinin büyük çoğunluğu sabit zamanlı planlarla çalışır: her fazın yeşil süresi, belirli bir talep
düzeyi için önceden hesaplanır ve gün boyunca değişmez. Talep plana uygun olduğu sürece bu yöntem yeterlidir; ancak bir
kolda kısa süreli ani artış (ör. ana aksta akşam çıkışı) ya da bir yan yoldan beklenmedik yoğun katılım olduğunda sabit
plan buna tepki veremez. Yoğun kolda kuyruk büyür, araçlar birden çok döngü bekler; aynı anda boş kollara gereksiz yeşil
süre verilmeye devam eder. Kuyruk, ardışık kavşaklarda komşu kavşağa taşarak etkisini koridor boyunca yayabilir.

Adaptif kontrolün amacı, sinyal planını ölçülen trafik durumuna göre değiştirmektir. Bu projede bu amaç, makine öğrenmesi
ya da pekiştirmeli öğrenme kullanılmadan, açıklanabilir **eşik tabanlı** kurallarla gerçekleştirilmiştir: kavşaklardaki
dedektörlerden gelen ölçümler gerçek zamanlı olarak işlenir, her kavşağın yoğunluk düzeyi belirlenir ve yoğunluk kalıcı
hale geldiğinde kavşağa önceden hazırlanmış alternatif planlardan uygun olanı uygulanır.

Projenin hedefleri şunlardır:

1. Gerçek bir kentsel koridorun (İnegöl, Bursa; Bölüm 2) OpenStreetMap verisinden SUMO simülasyon ağını oluşturmak.
2. Simülasyondan gelen dedektör verisini büyük veri bileşenleriyle (Kafka, Spark Structured Streaming, ClickHouse)
   gerçek zamanlı ve pencere tabanlı olarak işlemek (Bölüm 4).
3. Yoğunluk düzeylerine göre karar veren eşik tabanlı bir kontrol servisi geliştirmek ve kararları simülasyonda
   güvenli biçimde uygulamak (Bölüm 5).
4. Aynı trafik talebi altında sabit zamanlı ve adaptif kontrolü bekleme, kuyruk, seyahat süresi, throughput, hız ve
   duruş sayısı metrikleriyle karşılaştırmak; sistemin uçtan uca gecikmesini ölçmek (Bölüm 6, 7).
5. Sistemi modüler kurmak: farklı bir yol ağıyla yalnızca yapılandırma dosyaları değiştirilerek çalışabilmesi (Bölüm 3.5).

## 2. Seçilen gerçek konum

Çalışma alanı, İnegöl (Bursa) şehir merkezinde Nuri Doğrul Caddesi – Ankara Caddesi koridorudur. Koridor, aynı doğu–batı
aks üzerinde ardışık sıralanan üç sinyalize kavşaktan oluşur (Tablo 2.1). Kavşaklar arası mesafe 250–380 m'dir; bu kadar
yakın kavşaklarda bir kavşakta oluşan kuyruk komşu kavşağın yaklaşımına kadar uzanabilir. Bu yapı, proje dokümanındaki [1]
"trafik akışı açısından birbirini etkileyen en az üç bağlantılı sinyalize kavşak" şartını karşılar.

**Tablo 2.1.** Kavşaklar (batıdan doğuya)

| Kısa ad | Konum | Yaklaşık konum (enlem, boylam) | Yaklaşımlar |
|---|---|---|---|
| J1 | Atatürk Bulvarı merkez kavşağı | 40.08011, 29.50982 | Ana aks: Nuri Doğrul Cd. (J2 yönünden). Yan yollar: İstiklal Cd., Hekimzade Sk., Ahmet Akyollu Cd. |
| J2 | Nuri Doğrul Cd. – Yenişehir Cd. – Ankara Cd. | 40.07990, 29.51424 | Ana aks: Nuri Doğrul Cd. (iki yön). Güney kolu servis yolu olduğu için yan yol fazı yoktur. |
| J3 | Ankara Cd. – Mesudiye Cd. | 40.07985, 29.51715 | Ana aks: Nuri Doğrul Cd. (doğuya), Ankara Cd. (batıya). Yan yollar: Aygen Sk., Mesudiye Cd., Osmanbey Cd. |

![Şekil 2.1](figures/location_osm.png)

**Şekil 2.1.** Seçilen kavşaklar OpenStreetMap üzerinde (turuncu nokta: kavşaktaki trafik ışığı) [11]

Kavşaklar arası yaklaşık mesafe J1 → J2 ≈ 380 m, J2 → J3 ≈ 250 m'dir. Harita alanı (bbox: batı 29.5073, güney 40.0776,
doğu 29.5197, kuzey 40.0823) yaklaşık 1 km × 520 m'dir; yoğun senaryolarda kuyrukların ağ dışına taşmaması için her
kavşağın dış kollarında en az ~200 m pay bırakılmıştır.

Harita verisi OpenStreetMap'ten [11] (© OpenStreetMap katkıda bulunanlar, ODbL) 29.11.2026 tarihinde indirilmiş ve
`sim/network/inegol.osm` olarak depoya eklenmiştir. Gerçek trafik sayım verisi kullanılmamıştır; trafik talebi sentetik ve
tekrarlanabilir biçimde üretilmiştir (Bölüm 3.3). Kavşakların SUMO trafik ışığı kimlikleri ve dedektörleri
`config/network.yaml` dosyasında, konum ayrıntıları `docs/location.md` dosyasında yer alır.

J2'nin farklı bir rolü vardır: güney kolu bir servis yolu olduğundan kavşakta yan yol için ayrı bir faz bulunmaz. Bu
nedenle J2 için yalnızca ana aks planı (`main-long-green`) tanımlanmıştır ve kavşak, J1 ile J3 arasında ana aks akışını
taşıyan bir bağlantı kavşağı işlevi görür.

## 3. Veri / senaryo hazırlama süreci

### 3.1 Yol ağı

OSM verisi SUMO [2], [6] `netconvert` (1.28.0) ile simülasyon ağına dönüştürülmüştür. Tüm dönüştürme ayarları
`sim/network/inegol.netccfg` dosyasında saklanır; başlıcaları sinyalize kavşakların OSM ışık noktalarından tahmin
edilmesi (`--tls.guess-signals`), bölünmüş yollardaki parçalı kavşak ve ışıkların birleştirilmesi (`--tls.join`,
`--junctions.join`), yaya geçidi gibi basit ışıkların atılması (`--tls.discard-simple`) ve gereksiz geometrinin
temizlenmesidir. Üretilen ağda tam olarak üç trafik ışığı vardır ve bunlar J1, J2, J3 kavşaklarına karşılık gelir (Şekil 3.1).

![Şekil 3.1](figures/sumo_network.png)

**Şekil 3.1.** OSM verisinden üretilen SUMO ağı (yaklaşık 1 km × 520 m; açık gri çizgiler yaya ve servis yolları)

### 3.2 Dedektörler ve yaklaşım yönleri

Her kavşağın gerçek yaklaşım şeritlerine 100 m uzunluğunda E2 (alan) dedektörleri yerleştirilmiştir. SUMO'nun hazır aracı
(`generateTLSE2Detectors.py`) dedektörü tek bir şeride sığdırdığı için, OSM ağlarında kavşak öncesi şeritler çok kısa
parçalara bölündüğünde 0,1–0,2 m gibi kullanışsız dedektörler üretmiştir. Bu nedenle `sim/network/make_detectors.py`
yazılmıştır: betik, aynı ışığa ait iç bağlantı şeritlerini atlar, gerçek yaklaşım şeridinden geriye doğru düz giden yolu
izleyerek birden çok şeridi tek bir dedektörde birleştirir, başka bir sinyalize kavşağa ulaşınca durur ve binek aracın
giremediği şeritleri (servis, yaya, bisiklet) dışarıda bırakır. Sonuçta J1'de 4, J2'de 2, J3'te 5 olmak üzere 11 dedektör
oluşmuştur.

Her dedektöre bir yaklaşım yönü atanmıştır: koridor boyunca giden yaklaşımlar **ana aks (main)**, diğerleri **yan yol (side)**.
Bu ayrım hem ana aks / yan yol doluluğunun ayrı hesaplanmasında hem de alternatif planların seçiminde kullanılır (Bölüm 5).

### 3.3 Sinyal planları

**Sabit zamanlı plan (baseline).** SUMO'nun `tlsCycleAdaptation.py` aracıyla, normal senaryonun (seed 11) trafiğine göre
Webster yöntemiyle [3] hesaplanmıştır. İlk hesapta bazı fazlar 4 sn gibi gerçekçi olmayan yeşil süreler aldığı için en az yeşil
süre 10 sn, döngü 60–120 sn aralığıyla sınırlandırılmıştır. Ortaya çıkan döngüler J1 için 61 sn, J2 için 70 sn, J3 için 85 sn'dir.

**Alternatif planlar.** Sabit plandaki her yeşil faz, yeşil verdiği bağlantıların hangi yaklaşımdan geldiğine göre ana aks
fazı ya da yan yol fazı olarak sınıflandırılmış, sonra iki alternatif türetilmiştir (Tablo 3.1). Sarı süreler ve faz sırası
değişmez; döngü 120 sn'yi aşarsa uzatma orantılı olarak küçültülür (`sim/network/make_alt_plans.py`).

**Tablo 3.1.** Sinyal planları

| Plan | Tanım | Kavşaklar |
|---|---|---|
| `fixed` | Webster sabit planı (baseline) | J1, J2, J3 |
| `main-long-green` | Ana aks yeşil süreleri ×1,5 | J1, J2, J3 |
| `side-priority` | Yan yol yeşil süreleri ×1,5 | J1, J3 (J2'de yan yol fazı yok) |

Alternatif planların işe yaradığı, adaptif kontrolden önce her plan bütün koşu boyunca sabit tutularak doğrulanmıştır
(seed 11, toplam gecikme = zaman kaybı + ağa giriş gecikmesi). Ana aks yoğunluğunda `main-long-green` toplam gecikmeyi
254 sn'den 163 sn'ye (%36), yan yol yoğunluğunda `side-priority` 84 sn'den 62 sn'ye (%26) düşürmüştür. Normal trafikte
ise iki alternatif de sabit plandan kötüdür (ortalama bekleme 34,3 sn'ye karşı 40,2 ve 44,4 sn). Bu sonuç, alternatif
planların her zaman değil yalnızca yoğunluk anında devreye girmesi gerektiğini, yani adaptif kontrolün gerekçesini gösterir.

### 3.4 Trafik senaryoları

Talep, SUMO `randomTrips.py` ile sentetik olarak üretilir; ayarlar `config/scenarios.yaml` dosyasındadır ve rota dosyaları
`sim/scenarios/generate_routes.py` ile üretilir (Tablo 3.2). Yoğunluk senaryolarının temel trafiği, aynı seed ile normal
senaryodan birebir aynı üretilir; fark yalnızca eklenen akıştır. Her senaryo 3 farklı seed (11, 22, 33) ile 3600 sn
çalıştırılır ve aynı rota dosyası hem sabit hem adaptif koşuda kullanılır. Üretilen dosyalardan tarih ve bilgisayara özel
yol içeren başlıklar silindiği için aynı girdilerle her bilgisayarda birebir aynı dosyalar oluşur.

**Tablo 3.2.** Senaryolar

| Senaryo | Temel talep | Ek akış |
|---|---|---|
| `normal` | ~300 araç/sa (ortalama 12 sn'de bir araç), çoğunlukla ağ kenarlarından giriş-çıkış, en az 300 m yolculuk | — |
| `main-surge` | normal ile aynı | Ankara Cd.'den batıya, üç kavşağın ana aks dedektörlerinden geçen akış: 1200–2100. sn, +600 araç/sa |
| `side-inflow` | normal ile aynı | İstiklal Cd.'den J1'e katılıp Atatürk Bulvarı'na sağa dönen akış: 1200–2100. sn, +450 araç/sa |

Yan yol senaryosu için önce J3'teki Mesudiye Cd. denenmiştir; ancak J3'te üç ayrı yan yol fazı olduğundan `side-priority`
boş yan yolları da uzatmış ve sabit plandan kötü sonuç vermiştir. Bu nedenle yan yolları tek fazın taşıdığı J1 seçilmiştir.

### 3.5 Modülerlik: ikinci ağ ile çalıştırma

Sistemin belirli bir ağa bağlı olmadığını göstermek için SUMO `netgenerate` ile 3 kavşaklı yapay bir ızgara ağı (3×1,
kavşaklar arası 200 m) oluşturulmuştur (`sim/grid/`, `config/grid/`). Batı–doğu aks ana aks, kuzey–güney kollar yan yol
olarak tanımlanmış; dedektörler, Webster sabit planı, alternatif planlar ve senaryolar İnegöl ağıyla aynı betiklerle
üretilmiştir. Ağ seçimi `.env` dosyasındaki üç satırla (`NETWORK_CONFIG`, `SCENARIOS_CONFIG`, `SIM_CONFIG`) yapılır;
simülasyon, Spark, karar servisi ve Grafana kodunda hiçbir değişiklik gerekmez.

Izgarada `main-surge` senaryosu adaptif modda çalıştırıldığında sistem uçtan uca çalışmış (12 dedektör, saniyede 60 kayıt,
gönderim hatası yok). J1 1981. sn'de `main-long-green` planına geçmiş, yoğunluk bittikten sonra 2377. sn'de sabit plana
dönmüştür (Şekil 3.2). Geçiş, yoğunluğun başlangıcından (1200. sn) çok sonra, bitişinden (2100. sn) yaklaşık 2 dk önce
gelmiştir. Bu deneyde bir bulgu da ortaya çıkmıştır: ızgaranın 60 sn'lik döngüsü 30 sn'lik analiz pencereleriyle
hizalandığından, kapasitenin altındaki yoğunluklarda (600 ve 900 araç/sa) kırmızıya denk gelen pencere `medium`, yeşile
denk gelen pencere `low` düzeyinde kalmış ve art arda yoğun pencere oluşmamıştır. Karar servisi bunu doğru biçimde kalıcı
bir sıkışma olarak görmemiş, plan ancak kapasiteyi aşan talepte (1300 araç/sa) değişmiştir. Aynı hizalanma bu koşuda da
kuyruk her döngüde kısmen boşaldığı sürece sürmüş ve kararı geciktirmiştir; düzey ancak kuyruk döngüler boyunca birikince
art arda yoğun kalmıştır. Bu, sabit 30 sn'lik pencerenin döngü süresinin tam katı olan ağlarda tepki süresini uzattığını
gösterir; pencere süresi ya da ardışık pencere sayısı döngüye göre seçilerek iyileştirilebilir (Bölüm 8).

![Şekil 3.2](figures/grid_plan_timeline.png)

**Şekil 3.2.** İkinci ağda (3×1 ızgara) sinyal planı zaman çizelgesi ve kontrol kararları (`docs/figures/grid_plan_timeline.png`)

## 4. Yazılım mimarisi ve veri akışı

Sistem, birbirinden bağımsız servislerden oluşan ve Docker Compose ile tek komutla (`docker compose up -d`) başlatılan
bir akış mimarisidir (Şekil 4.1). Servisler birbirleriyle yalnızca Apache Kafka [4], [7] üzerinden haberleşir; her servisin
yapılandırması `config/` klasöründeki YAML dosyalarından ve `.env` dosyasından okunur, kod içinde sabit değer yoktur.
Mesaj biçimleri, topic adları ve tablo şemaları ekip tarafından ortak bir arayüz sözleşmesinde (`docs/contracts.md`)
sabitlenmiş ve her değişiklik sürüm numarasıyla kayda geçirilmiştir.

**Şekil 4.1.** Sistem mimarisi ve veri akışı (`docs/architecture.png`)

### 4.1 Bileşenler

**Tablo 4.1.** Sistem bileşenleri

| Bileşen | Teknoloji | Görev |
|---|---|---|
| Simülasyon ve sim runner | SUMO 1.28 + TraCI (Python) | Simülasyonu yürütür, dedektör ölçümlerini Kafka'ya yazar, gelen plan komutlarını SUMO'da uygular |
| Mesajlaşma | Apache Kafka 3.9 (KRaft) | Beş topic üzerinden servisler arası veri akışı |
| Analiz katmanı | Spark Structured Streaming 3.5 [5], [8] | Kavşak bazında pencere göstergeleri ve yoğunluk düzeyi |
| Kontrol katmanı | Python karar servisi | Eşik kuralları ile plan seçimi |
| Depolama | ClickHouse 25.8 | Ham ölçümler, pencere metrikleri, kararlar, gecikme ve süreklilik görünümleri |
| Görselleştirme | Grafana 12.2 | Gerçek zamanlı izleme paneli |

Analiz ve kontrol katmanları ayrı servislerdir: Spark yalnızca göstergeleri ve yoğunluk düzeyini hesaplar, karar
vermez; karar servisi ise Spark'tan bağımsız olarak yalnızca Kafka'daki pencere metriklerini okur (proje dokümanı
Bölüm 4). SUMO'ya tek bir TraCI bağlantısı açılır: ölçümleri üreten ve komutları uygulayan aynı süreçtir (sim runner).

### 4.2 Veri akışı

**Tablo 4.2.** Kafka topic'leri

| Topic | Üreten → Tüketen | İçerik |
|---|---|---|
| `traffic.raw` | Sim runner → Spark | Her dedektör (11 E2 dedektörü) için her simülasyon saniyesinde kuyruk, bekleme, hız, doluluk, araç sayısı |
| `traffic.metrics` | Spark → Karar servisi | 30 sn'lik pencerelerde kavşak göstergeleri ve yoğunluk düzeyi |
| `signal.commands` | Karar servisi → Sim runner | Plan değiştirme komutu (kavşak, eski/yeni plan, gerekçe) |
| `signal.applied` | Sim runner → ClickHouse | Komutun SUMO'da uygulanma sonucu |
| `spark.progress` | Spark → ClickHouse | Mikro-batch ilerleme bilgisi (işlenen kayıt/saniye) |

1. **Üretim.** Sim runner her simülasyon saniyesinde her dedektörün ölçümünü JSON olarak `traffic.raw` topic'ine
   yazar. Mesaj anahtarı kavşak kimliğidir; böylece aynı kavşağın mesajları sırasını korur. Her mesaj koşu kimliği
   (`run_id`), koşu içinde artan sıra numarası (`seq`) ve üretim zamanı (t0) taşır.
2. **Analiz.** Spark, olay zamanı olarak simülasyon saatini (`sim_time`) kullanır. Ölçümler önce kavşak × saniye
   düzeyinde, ardından 30 sn'lik ardışık (tumbling) pencerelerde birleştirilir; geç gelen kayıtlar için watermark
   2 sn'dir. Her pencere için ortalama ve en büyük kuyruk, ortalama bekleme, ortalama hız, doluluk (tüm dedektörler,
   ana aks, yan yol ve en dolu yaklaşım) hesaplanır. Yoğunluk düzeyi (düşük / orta / yüksek), doluluk, kuyruk ve
   bekleme eşiklerinin en yükseği olarak belirlenir. Sonuç, t1 damgasıyla `traffic.metrics` topic'ine yazılır.
3. **Karar.** Karar servisi her koşu ve kavşak için bir durum makinesi tutar (Bölüm 5). Plan değişikliği gerektiğinde
   komutu t2 damgasıyla `signal.commands` topic'ine yazar. Kontrol türü koşu kimliğinden okunur; sabit zamanlı
   koşulara komut üretilmez.
4. **Uygulama.** Sim runner komutu sinyal döngüsünün sonunda (faz 0'a dönüşte) `traci.trafficlight.setProgram` ile
   uygular ve sonucu t3 damgasıyla `signal.applied` topic'ine yazar. Bekleyen bir komutun yerine yenisi gelirse
   eskisi "superseded", koşu bitiminde uygulanamayanlar "run_ended" olarak raporlanır.
5. **Depolama ve izleme.** ClickHouse beş topic'i Kafka Engine tablolarıyla doğrudan okur ve materialized view'lar
   aracılığıyla kalıcı tablolara yazar; servisler ClickHouse'a ayrıca yazmaz. Grafana paneli (koddan üretilir,
   provisioning ile yüklenir) üç kavşağın anlık yoğunluk düzeyini, seçili sinyal planını, kuyruk ve bekleme
   grafiklerini, plan değişikliği zaman çizelgesini, gecikme ve süreklilik göstergelerini gösterir.

### 4.3 Gecikme ölçümü

Her mesaj zincir boyunca zaman damgalarını taşır: t0 (üretim), t1 (Spark pencere çıktısı), t2 (karar), t3 (SUMO'da
uygulama). Uçtan uca gecikme t3 − t0, analiz katmanı gecikmesi t1 − t0 olarak ClickHouse görünümlerinde
(`latency`, `window_continuity`) hesaplanır. İşlenen kayıt/saniye Spark'ın mikro-batch ilerleme bilgisinden;
veri akışının sürekliliği ise `seq` boşluklarından (kayıp ve tekrar eden mesaj) ve beklenen kayıt sayısının altında
kalan pencerelerden ölçülür.

### 4.4 Koşu izolasyonu

Her deney koşusu benzersiz bir koşu kimliği taşır. Spark işi her koşu öncesinde bu kimlikle yeniden başlatılır ve
ayrı bir checkpoint kullanır; böylece önceki koşunun watermark durumu yeni koşuyu etkilemez. Koşu bitince sim runner
bir "koşu sonu" işareti gönderir; işaret Spark'ın watermark'ını ilerleterek son pencerelerin de yazılmasını sağlar ve
ClickHouse'a alınmaz. Deney koşturucu (`experiments/run_matrix.py`) bu adımları senaryo × kontrol türü × seed
matrisinin her koşusu için otomatik uygular.

### 4.5 Watermark ve simülasyon hızı kararı

Simülasyon gerçek zamanın `SIM_SPEED` katı hızda koşar. Gecikmenin karar kalitesini bozmaması için ölçüt, Spark
gecikmesinin simülasyon saniyesine çevrildiğinde yarım pencereden (15 sn) kısa olması ve hiç eksik pencere
olmamasıdır. Normal senaryoda 900 sn'lik koşularla üç ayar karşılaştırılmıştır (Tablo 4.3).

**Tablo 4.3.** Watermark ve simülasyon hızı ölçümü (Spark gecikmesi t1 − t0, 90 pencere)

| Deneme | Watermark | `SIM_SPEED` | p50 | p95 | En kötü | En kötü (sim. sn) | Eksik pencere |
|---|---|---|---|---|---|---|---|
| A | 10 sn | 5 | 4,03 sn | 4,26 sn | 4,31 sn | 21,5 | 0 |
| **B** | **2 sn** | **5** | **2,27 sn** | **2,54 sn** | **2,63 sn** | **13,1** | **0** |
| C | 2 sn | 10 | 2,03 sn | 2,58 sn | 2,62 sn | 26,2 | 0 |

Ölçütü yalnızca B sağlamıştır. Gecikmenin büyük kısmı gerçek zamanda sabit (tetikleme aralığı ve mikro-batch işleme
süresi) olduğundan, simülasyon hızı arttıkça simülasyon saniyesi cinsinden gecikme büyümektedir. Seçilen ayarla
normal senaryonun 1 saatlik tam koşusunda 39.589 kaydın tamamı işlenmiş, 360 pencerenin hiçbiri eksik kalmamış ve en
kötü Spark gecikmesi 2,70 sn (13,5 simülasyon saniyesi) ölçülmüştür.

## 5. Eşik mantığı

Eşik mantığı iki aşamalıdır: Spark her kavşak için 30 sn'lik pencerelerde bir **yoğunluk düzeyi** hesaplar, karar servisi
ise bu düzeylerin zaman içindeki seyrine bakarak **plan değişikliğine** karar verir. Analiz (Spark) ve kontrol (karar
servisi) ayrı servislerdir; tüm eşikler ve kurallar `config/thresholds.yaml` dosyasından okunur.

### 5.1 Yoğunluk düzeyleri

Her pencere için üç gösterge hesaplanır ve her biri iki eşikle düşük / orta / yüksek düzeye ayrılır (Tablo 5.1). Kavşağın
düzeyi, üç göstergenin en yüksek düzeyidir (`combine: max`); böylece tek bir göstergedeki belirgin artış yoğunluğu
yakalamaya yeter.

**Tablo 5.1.** Düzey eşikleri (`config/thresholds.yaml` → `levels`)

| Gösterge | Hesaplama (30 sn pencere) | Orta (medium) | Yüksek (high) |
|---|---|---|---|
| Doluluk (%) | Kavşağın dedektörlerinin ortalama doluluğu | ≥ 30 | ≥ 60 |
| Kuyruk (araç) | Her saniyede kavşaktaki duran araç toplamı, pencere ortalaması | ≥ 5 | ≥ 15 |
| Bekleme (sn) | Dedektörlerdeki araçların araç ağırlıklı ortalama bekleme süresi | ≥ 20 | ≥ 45 |

Pencereler olay zamanına (simülasyon saati) göre oluşturulur ve 2 sn'lik watermark ile kapatılır (Bölüm 4.5). Ayrıca
ana aks ve yan yol doluluğu ayrı ayrı hesaplanır; bunlar düzeyi değil, seçilecek planın yönünü belirler.

### 5.2 Karar kuralları

Karar servisi her kavşağı ayrı izler ve şu kuralları uygular (Tablo 5.2):

1. **Ardışık pencere şartı:** Kavşak sabit plandayken düzey **art arda 3 pencere** (90 sn) `medium` veya üstündeyse yoğun
   plana geçilir. Tek bir yoğun pencere (ör. bir döngüde birikip boşalan kuyruk) plan değiştirmez.
2. **Yön → plan:** Yan yol doluluğu ana aks doluluğundan büyükse `side-priority`, değilse `main-long-green` seçilir.
   Kavşakta seçilen plan yoksa (J2'de yan yol planı) ana aks planı kullanılır.
3. **Histerezis:** Yoğun plandan çıkış için farklı ve daha düşük bir düzey kullanılır: düzey **art arda 2 pencere** `low`
   olunca sabit plana dönülür. Giriş ve çıkış düzeyleri farklı olduğundan, düzey eşiğin çevresinde gidip geldiğinde plan
   sürekli değişmez (titreşim önlenir).
4. **Minimum kontrol aralığı:** Aynı kavşakta iki plan değişikliği arasında en az 90 simülasyon saniyesi olmalıdır.
5. **Ardışıklık:** Pencereler art arda gelmezse (eksik pencere) sayaçlar sıfırlanır.

**Tablo 5.2.** Karar kuralları (`config/thresholds.yaml` → `control`)

| Kural | Değer |
|---|---|
| Yoğun plana giriş | Düzey 3 ardışık pencere `medium` veya üstü |
| Sabit plana dönüş | Düzey 2 ardışık pencere `low` |
| İki plan değişikliği arası en az süre | 90 sn (simülasyon) |
| Yön → plan | ana aks → `main-long-green`, yan yol → `side-priority` |

Karar servisi kararını `signal.commands` topic'ine yazar; sim runner komutu hemen değil, kavşağın o anki döngüsü bitince
(faz 0'a dönüşte) uygular. Böylece bir fazın ortasında plan değiştirilmez ve sürücüler için tutarsız bir sinyal dizisi
oluşmaz. Uygulama sonucu `signal.applied` topic'ine yazılır; aynı kavşak için bekleyen bir komut varken yenisi gelirse
eskisi iptal edilmiş olarak raporlanır. Karar servisi yalnızca adaptif koşulara komut üretir; sabit koşularda plan hiç
değişmez.

### 5.3 Kalibrasyon

İlk tasarımda histerezis doluluk eşikleriyle (giriş %60, çıkış %45) tanımlanmıştı. Ancak koşularda ortalama doluluk hiçbir
kavşakta %20'yi geçmemiş, yüksek düzey yalnızca kuyruk eşiğinden gelmiştir. Doluluk ortalaması, boş yaklaşımlar yüzünden
tek bir yaklaşımdaki yoğunluğu gizlemektedir. Bu nedenle histerezis, üç göstergeyi birleştiren düzey üzerinden
tanımlanmıştır.

İkinci adımda giriş düzeyi `high` iken yoğunluk anında `high` ve `medium` pencereler art arda gelmiş; ana aks yoğunluğunda
ilk karar ancak 1740. sn'de çıkmış, yan yol yoğunluğunda ise hiç karar çıkmamıştır. Giriş düzeyi `medium` (ve üstü)
yapılınca bu kalibrasyon koşusunda normal senaryoda hiçbir plan değişikliği olmamıştır (3600 sn'lik deney koşularında normal
senaryoda da 2–10 komut üretilmiştir; Bölüm 7.2). Yoğun senaryolarda ise ilk plan değişikliği, yoğunluğun başlamasından
(1200. sn) main-surge'de J3'te ~160 sn, J1'de ~450 sn, side-inflow'da J1'de ~200 sn sonra uygulanmıştır (Tablo 5.3).

**Tablo 5.3.** Kalibrasyon koşuları (seed 11, adaptif, 2700 sn; giriş düzeyi `medium`)

| Senaryo | Kararlar (uygulama anı, sim sn) | Ort. bekleme (önceki: giriş `high`) |
|---|---|---|
| normal | yok | 33,6 sn |
| main-surge | J3 → main-long-green 1361, J1 → main-long-green 1648; J3 → fixed 2418, J1 → fixed 2598 | 134,2 sn (164,2) |
| side-inflow | J1 → side-priority 1404, → fixed 1750, → side-priority 1934, → fixed 2280 | 36,2 sn (59,7) |

Nihai sonuçlar 3 seed ve SUMO yolculuk çıktıları (tripinfo) üzerinden Bölüm 7'de verilmiştir.

## 6. Deneysel tasarım

### 6.1 Deney matrisi

Sabit zamanlı ve eşik tabanlı adaptif kontrol, üç senaryoda ve her senaryo için üç farklı seed (11, 22, 33) ile
çalıştırılmıştır: 3 senaryo × 2 kontrol türü × 3 seed = 18 koşu (Tablo 6.1). Tüm koşular deney koşturucu
(`experiments/run_matrix.py`) ile tek komutla ve aynı sırayla yürütülmüştür.

**Tablo 6.1.** Senaryolar

| Senaryo | Açıklama | Talep |
|---|---|---|
| normal (S1) | Ağ genelinde dengeli, sentetik talep | ~300 araç/saat (ortalama 12 sn'de bir araç) |
| main-surge (S2) | Belirli yönde ani talep artışı: Ankara Cd.'den batıya, üç kavşağın ana aksından geçen akış | Normal talep + 1200–2100. sn arası 600 araç/saat |
| side-inflow (S3) | Yan yoldan yüksek katılım: İstiklal Cd.'den J1'e | Normal talep + 1200–2100. sn arası 450 araç/saat |

Yoğun senaryoların temel trafiği, aynı seed'le üretilen normal senaryoyla araç araç aynıdır; senaryolar arasındaki
tek fark ek akıştır.

### 6.2 Sabit tutulan koşullar

Adil karşılaştırma için iki kontrol türünde şunlar aynıdır:
- **Ağ ve sinyal planları:** aynı SUMO ağı; sabit zamanlı plan (Webster yöntemi) iki türde de başlangıç planıdır.
- **Talep:** aynı seed'in rota dosyası; aynı seed her iki türde araç araç aynı talebi üretir.
- **Süre ve başlangıç:** her koşu boş ağla başlar ve 3600 simülasyon saniyesi sürer. Ayrı bir ısınma süresi
  uygulanmamıştır; yoğun senaryolarda ek akıştan önceki 1200 sn iki türde de aynı normal trafikle geçer.
- **Sistem ayarları:** `SIM_SPEED` = 5, watermark 2 sn, 30 sn'lik pencereler (Bölüm 4.5); her koşuda Spark yeniden
  başlatılır (koşu izolasyonu, Bölüm 4.4).

Tekrarlanabilirlik doğrulanmıştır: aynı senaryo ve seed, SUMO'nun doğrudan çalıştırılmasıyla ve tüm sistemin Docker
içinde TraCI ile çalıştırılmasıyla birebir aynı sonucu vermiştir (side-inflow, seed 11, sabit plan: 338 araç,
ortalama bekleme 58,61 sn).

### 6.3 Metrikler

**Tablo 6.2.** Değerlendirme metrikleri

| Metrik | Tanım | Kaynak |
|---|---|---|
| Ortalama bekleme | Aracın hızının 0,1 m/s'nin altında geçirdiği toplam süre, araç başına | SUMO tripinfo (`waitingTime`) |
| Ortalama kuyruk | Kavşakta duran araç sayısı, 30 sn'lik pencerelerin ortalaması | ClickHouse `metrics` |
| Ortalama seyahat süresi | Ağa girişten çıkışa geçen süre | tripinfo (`duration`) |
| Throughput | Saatte yolculuğunu tamamlayan araç sayısı | tripinfo (varış sayısı / süre) |
| Ortalama hız | Toplam kat edilen yol / toplam seyahat süresi | tripinfo (`routeLength`, `duration`) |
| Ortalama duruş sayısı | Aracın durma sayısı | tripinfo (`waitingCount`) |
| Ortalama zaman kaybı | Serbest akışa göre kayıp süre | tripinfo (`timeLoss`) |
| Ağa giriş gecikmesi | Kuyruk nedeniyle aracın ağa girmeden beklediği süre | tripinfo (`departDelay`) |
| Toplam gecikme | Zaman kaybı + ağa giriş gecikmesi | tripinfo (`timeLoss` + `departDelay`) |
| Uçtan uca gecikme | t3 − t0, ortalama ve p95 | ClickHouse `latency` |
| Analiz katmanı gecikmesi | t1 − t0, ortalama ve p95 | ClickHouse `window_continuity` |
| İşlenen kayıt/saniye | Spark mikro-batch başına | ClickHouse `spark_progress` |
| Veri akışının sürekliliği | Kayıp mesaj oranı (`seq` boşlukları), eksik pencere oranı | `raw_continuity`, `window_continuity` |

Trafik metrikleri SUMO'nun yolculuk sonu çıktısından (`tripinfo`) hesaplanır (`experiments/tripinfo.py`). Koşu
bitiminde ağda kalan araçlar da hesaba katılır (`--tripinfo-output.write-unfinished`); aksi halde en uzun bekleyen
araçlar sonuçlardan düşer ve sıkışık koşular olduğundan iyi görünürdü.

### 6.4 Karşılaştırma yöntemi

Her senaryo ve kontrol türü için metrikler üç seed üzerinden ortalama ± standart sapma olarak verilir. Adaptif
kontrolün sabit zamanlıya göre iyileşmesi:

iyileşme (%) = (sabit − adaptif) / sabit × 100

olarak hesaplanır; yüksek değerin iyi olduğu metriklerde (throughput, ortalama hız) işaret terstir:
(adaptif − sabit) / sabit × 100. Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir. Hesaplamalar ve
grafikler `experiments/analyze.py` ile üretilir.

### 6.5 Deney ortamı

Tüm koşular tek bir dizüstü bilgisayarda yapılmıştır: Intel Core Ultra 5 225U işlemci, 24 GB RAM, Windows 11, WSL 2
üzerinde Docker Desktop; ekran kartı kullanılmamıştır. Ön denemelerde bilgisayar pille çalışırken Spark mikro-batch
süresinin yaklaşık iki katına çıktığı (754 ms → 1566 ms) ve analiz gecikmesinin p95 değerinin 3,2 sn'den 5,3 sn'ye
yükseldiği görülmüştür. Bu nedenle tüm deney koşuları bilgisayar prizdeyken ve en yüksek güç modunda yapılmıştır.

## 7. Sonuçlar

Bu bölümdeki sonuçlar 18 koşunun tamamından (3 senaryo × 2 kontrol türü × 3 seed, her biri 3600 sn) elde
edilmiştir. Tüm koşularda veri akışı kesintisizdir: kayıp mesaj ve eksik pencere oranı 0'dır (Tablo 7.3). Değerler
seed ortalaması ± standart sapma olarak verilmiş, iyileşme Bölüm 6.4'teki formülle hesaplanmıştır (pozitif değer
adaptif kontrolün daha iyi olduğunu gösterir).

### 7.1 Trafik performansı

**Tablo 7.1.** Trafik metrikleri (seed ortalaması ± std, n = 3)

| Senaryo | Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---|---|---|
| normal | Ortalama bekleme (sn) | 33,42 ± 2,28 | 33,20 ± 2,23 | +0,7 |
| | Ortalama kuyruk (araç) | 0,60 ± 0,02 | 0,60 ± 0,02 | +0,2 |
| | Ortalama seyahat süresi (sn) | 108,32 ± 3,91 | 107,89 ± 3,64 | +0,4 |
| | Throughput (araç/sa) | 291,3 ± 1,2 | 291,7 ± 0,6 | +0,1 |
| | Ortalama hız (m/s) | 8,57 ± 0,14 | 8,60 ± 0,15 | +0,3 |
| | Ortalama duruş sayısı | 1,24 ± 0,08 | 1,22 ± 0,07 | +1,5 |
| | Ortalama zaman kaybı (sn) | 57,25 ± 3,24 | 56,85 ± 3,02 | +0,7 |
| | Ortalama ağa giriş gecikmesi (sn) | 0,02 ± 0,03 | 0,11 ± 0,15 | ihmal edilebilir |
| | Ortalama toplam gecikme (sn) | 57,27 ± 3,21 | 56,95 ± 3,09 | +0,5 |
| main-surge | Ortalama bekleme (sn) | 151,90 ± 32,32 | 128,40 ± 22,75 | **+15,5** |
| | Ortalama kuyruk (araç) | 3,29 ± 0,41 | 3,25 ± 0,40 | +1,2 |
| | Ortalama seyahat süresi (sn) | 253,52 ± 38,69 | 223,06 ± 25,22 | +12,0 |
| | Throughput (araç/sa) | 436,0 ± 9,0 | 435,7 ± 8,6 | −0,1 |
| | Ortalama hız (m/s) | 4,52 ± 0,62 | 5,07 ± 0,47 | +12,3 |
| | Ortalama duruş sayısı | 3,23 ± 0,46 | 2,71 ± 0,28 | +16,1 |
| | Ortalama zaman kaybı (sn) | 197,55 ± 37,48 | 167,90 ± 24,76 | +15,0 |
| | Ortalama ağa giriş gecikmesi (sn) | 9,07 ± 5,83 | 1,34 ± 1,63 | +85,3 |
| | Ortalama toplam gecikme (sn) | 206,62 ± 43,28 | 169,23 ± 26,32 | **+18,1** |
| side-inflow | Ortalama bekleme (sn) | 51,07 ± 17,05 | 37,87 ± 5,76 | **+25,8** |
| | Ortalama kuyruk (araç) | 1,33 ± 0,35 | 1,08 ± 0,15 | +18,9 |
| | Ortalama seyahat süresi (sn) | 117,76 ± 21,79 | 100,99 ± 7,07 | +14,2 |
| | Throughput (araç/sa) | 399,7 ± 11,9 | 399,7 ± 11,2 | 0,0 |
| | Ortalama hız (m/s) | 6,53 ± 1,27 | 7,40 ± 0,54 | +13,4 |
| | Ortalama duruş sayısı | 1,63 ± 0,43 | 1,31 ± 0,14 | +19,8 |
| | Ortalama zaman kaybı (sn) | 77,09 ± 21,58 | 60,85 ± 7,50 | +21,1 |
| | Ortalama ağa giriş gecikmesi (sn) | 0,72 ± 0,59 | 0,18 ± 0,25 | +75,3 |
| | Ortalama toplam gecikme (sn) | 77,81 ± 22,13 | 61,03 ± 7,72 | **+21,6** |

Normal senaryoda iki kontrol türü arasında anlamlı fark yoktur (tüm metriklerde %2'nin altında); talep sabit planın
kapasitesi içinde kaldığından adaptif kontrolün düzeltecek bir durumu yoktur. Ağa giriş gecikmesinin yüzde değişimi
bu senaryoda verilmemiştir: her iki değer de 0,2 sn'nin altındadır ve oran anlamsız derecede büyük çıkmaktadır.

Yoğun senaryolarda adaptif kontrol tüm gecikme metriklerini iyileştirmiştir. Ortalama bekleme side-inflow'da
%25,8, main-surge'de %15,5; toplam gecikme sırasıyla %21,6 ve %18,1 azalmıştır. Duruş sayısındaki düşüş
(%16–20) ve ortalama hızdaki artış (%12–13) aynı yöndedir. main-surge'de en büyük göreli kazanç ağa giriş
gecikmesindedir (%85,3): sabit planda ana aks girişinde biriken kuyruk yeni araçların ağa girmesini geciktirirken,
ana aksa uzun yeşil verilmesi bu birikimi büyük ölçüde önlemiştir. Adaptif kontrolün standart sapması her iki yoğun
senaryoda da daha düşüktür; yani sonuç seed'e daha az bağlıdır.

Throughput iki kontrol türünde aynıdır. Bu beklenen bir sonuçtur: tüm senaryolarda toplam talep ağın kapasitesinin
altındadır ve araçların neredeyse tamamı koşu bitmeden yolculuğunu tamamlar; kontrol türü araçların *ne kadar
sürede* geçtiğini değiştirir, *kaç aracın* geçtiğini değil. Ortalama kuyrukta main-surge'deki küçük fark (%1,2),
kuyruğun üç kavşak ve tüm koşu (yoğunluğun olmadığı 45 dakika dahil) üzerinden ortalanmasından kaynaklanır;
kavşak bazında etki Şekil 7.2 ve 7.3'te görülmektedir.

![Şekil 7.1](figures/bar_traffic.png)

**Şekil 7.1.** Senaryo bazında trafik metrikleri (seed ortalaması, hata çubukları = std)

### 7.2 Kontrol kararları

**Tablo 7.2.** Seed bazında adaptif kontrol: plan değişikliği komutu sayısı ve ortalama bekleme

| Senaryo | Seed | Komut sayısı | Bekleme – sabit (sn) | Bekleme – adaptif (sn) | İyileşme % |
|---|---|---|---|---|---|
| normal | 11 | 2 | 33,93 | 34,06 | −0,4 |
| | 22 | 10 | 35,40 | 34,87 | +1,5 |
| | 33 | 2 | 30,93 | 30,67 | +0,8 |
| main-surge | 11 | 4 | 187,41 | 115,85 | +38,2 |
| | 22 | 14 | 144,07 | 154,66 | −7,4 |
| | 33 | 8 | 124,21 | 114,68 | +7,7 |
| side-inflow | 11 | 4 | 55,01 | 37,45 | +31,9 |
| | 22 | 12 | 65,80 | 43,82 | +33,4 |
| | 33 | 4 | 32,39 | 32,33 | +0,2 |

Her yoğun plan dönemi iki komuttan oluşur (yoğun plana geçiş ve sabit plana dönüş). Kazanç, sabit planın ne kadar
sıkıştığına bağlıdır: sabit planda bekleme yüksek olan koşularda (main-surge s11, side-inflow s11 ve s22) iyileşme
%30'un üzerindedir; side-inflow s33'te ise ek akış sabit planı zorlamadığından (bekleme normal senaryo düzeyinde)
fark yoktur. main-surge s22'de adaptif kontrol sabit plandan %7,4 kötü sonuç vermiştir; bu koşuda 14 komutla en
sık plan değişikliği yapılmıştır. Sık geçişlerde her değişiklik döngü sonunda uygulandığından (Bölüm 4.2) plan
çoğu zaman talebin gerisinde kalmaktadır. Normal senaryoda da kısa süreli yoğunlaşmalar nedeniyle 2–10 komut
üretilmiş, ancak bunların trafiğe etkisi %2'nin altında kalmıştır.

![Şekil 7.2](figures/queue_side-inflow.png)

**Şekil 7.2.** side-inflow, J1: kuyruk ve plan değişim anları (seed 11)

Şekil 7.2'de yan yol akışı 1200. sn'de başlamakta, J1 yaklaşık 1400. sn'de yan yol öncelikli plana
(`side-priority`) geçmektedir. Sabit planda kuyruk 12–16 araç arasında salınırken adaptif kontrolde çoğunlukla
2–6 araçta kalmaktadır. Akış 2100. sn'de bittikten sonra kavşak yaklaşık 2280. sn'de sabit plana dönmektedir;
arada bir kez sabit plana dönülüp (1750. sn) yeniden yan yol planına geçilmiştir (1934. sn).

![Şekil 7.3](figures/queue_main-surge.png)

**Şekil 7.3.** main-surge, J1: kuyruk ve plan değişim anları (seed 11)

Şekil 7.3'te J1 ana aks uzun yeşil planına (`main-long-green`) yaklaşık 1650. sn'de, yani yoğunluk başladıktan
450 sn sonra geçmekte ve 2600. sn civarında sabit plana dönmektedir. Bu grafikte J1'in ortalama kuyruğu adaptif
kontrolde daha yüksektir (en çok 24 araç): ana aksa verilen uzun yeşil süresince yan yollar daha uzun beklemektedir.
Buna rağmen ana aks boyunca üç kavşaktan geçen yoğun akış hızlandığından ağ genelinde bekleme bu koşuda %38,2
azalmıştır (Tablo 7.2). Yani adaptif kontrol kuyruğu kavşaklar ve yaklaşımlar arasında yeniden dağıtmakta, toplam
gecikmeyi azaltmaktadır.

### 7.3 Sistem performansı ve gecikme

**Tablo 7.3.** Sistem metrikleri (koşu ortalaması ± std; uçtan uca gecikme yalnızca adaptif koşularda oluşur)

| Metrik | Sabit | Adaptif |
|---|---|---|
| Uçtan uca gecikme t3 − t0, ortalama (sn) | — | 11,76 ± 3,57 |
| Uçtan uca gecikme t3 − t0, p95 (sn) | — | 15,74 ± 2,53 |
| Spark gecikmesi t1 − t0, ortalama (sn) | 2,58 ± 0,27 | 2,42 ± 0,23 |
| Spark gecikmesi t1 − t0, p95 (sn) | 2,66 ± 0,30 | 2,53 ± 0,26 |
| İşlenen kayıt/sn (Spark) | 126,8 ± 8,8 | 130,6 ± 18,0 |
| Kayıp mesaj oranı (%) | 0 | 0 |
| Eksik pencere oranı (%) | 0 | 0 |

Analiz katmanı gecikmesi (t1 − t0) tüm koşularda 2–3 sn arasındadır (medyan 18 koşuda 2,55 sn, adaptif koşularda 2,41 sn); bu, 2 sn'lik watermark ile
mikro-batch süresinin toplamına karşılık gelir ve Bölüm 4.5'teki ölçümle uyumludur. Uçtan uca gecikme (t3 − t0)
3–22 sn arasında dağılmaktadır (medyan 11,50 sn). Bu sürenin yaklaşık 2,5 sn'si analiz katmanına aittir;
büyük kısmı ise komutun sinyal döngüsünün sonuna kadar bekletilmesinden kaynaklanır (Bölüm 4.2). Komut döngünün
hangi anında geldiğine bağlı olarak bu bekleme sıfır ile bir döngü süresi arasında değiştiğinden dağılım geniştir
(Şekil 7.4). `SIM_SPEED` = 5 ile 11,5 sn'lik gerçek zamanlı gecikme yaklaşık 57 simülasyon saniyesine karşılık
gelir. 30 sn'lik pencere ve N = 3 ardışık pencere kuralıyla birlikte, yoğunluğun başlamasından planın değişmesine
kadar geçen süre birkaç dakikayı bulmaktadır (Şekil 7.2–7.3). Bu gecikmenin etkisi Bölüm 8'de tartışılmaktadır.

Spark saniyede ortalama 127–131 kayıt işlemiştir. Sistem simülasyonun ürettiği akışa (11 dedektör × saniyede 1
ölçüm × `SIM_SPEED` 5 = saniyede 55 kayıt) rahatça yetişmektedir; 18 koşuda toplam 712.602 kaydın hiçbiri
kaybolmamış ve hiçbir pencere eksik kalmamıştır.

![Şekil 7.4](figures/latency_dist.png)

**Şekil 7.4.** Gecikme dağılımları: Spark gecikmesi (pencere başına) ve uçtan uca gecikme (karar başına), adaptif koşular

## 8. Tartışma

**Bulguların değerlendirmesi.** Eşik tabanlı adaptif kontrol, yalnızca sabit planın gerçekten sıkıştığı durumlarda fayda
sağlamıştır: kazanç, sabit planda beklemenin yüksek olduğu koşularda %30'u aşmış, ek akışın sabit planı zorlamadığı koşularda
sıfıra yakın kalmıştır (Tablo 7.2). Normal trafikte kayda değer bir kayıp olmaması, kuralların gereksiz müdahaleyi büyük ölçüde
önlediğini gösterir. Throughput'un değişmemesi, talebin ağ kapasitesinin altında kalmasının doğal sonucudur; kontrol araçların
ne kadar sürede geçtiğini değiştirmiştir. Adaptif kontrol kuyruğu ortadan kaldırmamış, yaklaşımlar arasında yeniden dağıtmıştır:
main-surge'de J1'in yan yolları daha uzun beklerken ana aks boyunca toplam gecikme azalmıştır (Şekil 7.3).

**Tepki süresi.** Yoğunluğun başlamasından planın değişmesine kadar geçen süre 160–450 sn'dir (Bölüm 5.3). Bu sürenin bir
kısmı sistem gecikmesinden (uçtan uca medyan 11,5 sn gerçek zaman ≈ 57 simülasyon sn), büyük kısmı karar kuralının kendisinden kaynaklanır: 30 sn'lik
pencereler, art arda 3 pencere şartı ve komutun döngü sonunda uygulanması. Bu tercih bilinçlidir; daha kısa pencere ya da
daha düşük N tepkiyi hızlandırır, ancak kısa süreli dalgalanmalarda gereksiz plan değişikliğini artırır. Nitekim normal
senaryoda bile seed'e göre 2–10 komut üretilmiş, main-surge seed 22'de en sık plan değişikliği (14 komut) yapılan koşu
sabit plandan %7,4 kötü sonuç vermiştir. Sık geçişlerde her değişiklik döngü sonunu beklediği için plan talebin gerisinde
kalmaktadır. İkinci ağda görülen pencere–döngü hizalanması (Bölüm 3.5) da pencere süresinin sinyal döngüsünden bağımsız
seçilmesinin bir sınırlılığıdır.

**Sınırlılıklar.**
- J2'de yan yol fazı olmadığı için tek alternatif ana aks planıdır.
- Kavşak yoğun plandayken baskın yön değişirse doğrudan diğer alternatife geçilmez, önce sabit plana dönülür.
- Doluluk ortalaması boş yaklaşımlar nedeniyle düşük kalır; tek bir yaklaşımdaki yoğunluğu gösteren en dolu yaklaşım
  göstergesi (`max_approach_occupancy_pct`) hesaplanmakta ancak kararlarda henüz kullanılmamaktadır.
- Kavşaklar birbirinden bağımsız kontrol edilir; ardışık kavşaklar arasında koordinasyon (yeşil dalga) yoktur.
- Talep sentetiktir ve gerçek sayım verisiyle doğrulanmamıştır; deneyler tek bir bilgisayarda `SIM_SPEED` = 5 ile
  yapılmıştır. Daha yavaş bir donanımda ya da daha yüksek simülasyon hızında sistem gecikmesi artabilir (Bölüm 4.5).

**Gelecek çalışmalar.** Pencere süresinin ve ardışık pencere sayısının kavşağın döngü süresine göre seçilmesi, yoğun planlar
arasında doğrudan yön değişimi kuralı, en dolu yaklaşım göstergesinin karar kurallarına katılması, kavşaklar arası
koordinasyon ve öğrenen kontrol yöntemleriyle karşılaştırma bu çalışmanın doğal devamıdır.

## 9. Kullanılan harita, veri kaynağı ve üçüncü taraf kütüphaneler

Yol ağı OpenStreetMap'ten alınmıştır (© OpenStreetMap katkıda bulunanlar, ODbL lisansı). Veri 29.11.2026 tarihinde
OpenStreetMap API'sinden (bbox 29.5073, 40.0776, 29.5197, 40.0823) indirilmiş ve `sim/network/inegol.osm` olarak
depoya eklenmiştir. Gerçek trafik sayım verisi kullanılmamıştır; trafik talebi sentetik ve tekrarlanabilir biçimde
üretilmiştir (Bölüm 3).

**Tablo 9.1.** Kullanılan yazılım ve kütüphaneler

| Kaynak / kütüphane | Sürüm | Kullanım |
|---|---|---|
| OpenStreetMap | 29.11.2026 indirmesi | Yol ağı |
| SUMO (netconvert, TraCI, sumolib) | 1.28.0 | Ağ üretimi, trafik simülasyonu, sinyal kontrolü |
| Apache Kafka (KRaft) | 3.9.1 | Servisler arası mesajlaşma |
| Apache Spark Structured Streaming (PySpark) | 3.5.5 | Pencere tabanlı akış analizi |
| ClickHouse | 25.8 | Zaman serisi depolama, Kafka Engine ile veri alımı |
| Grafana + grafana-clickhouse-datasource | 12.2.0 | Gerçek zamanlı izleme paneli |
| Python | 3.11 (servisler, MARL ortamı), 3.10+ (deney ve analiz betikleri) | Sim runner, karar servisi, betikler |
| confluent-kafka | 2.16.2 | Sim runner ve karar servisi Kafka istemcisi |
| kafka-python | 2.0.2 | Spark ilerleme bilgisinin (`spark.progress`) Kafka'ya yazılması |
| PyYAML | 6.0.2 | Yapılandırma dosyalarının okunması |
| matplotlib | 3.11.2 | Sonuç grafikleri (`experiments/analyze.py`, `experiments/marl/plot_comparison.py`) |
| sumo-rl [12] | 1.4.5 | SUMO'nun çok ajanlı öğrenme ortamı olarak kullanılması (Ek A) |
| EPyMARL [13] | commit fe272a3 | MAPPO, QMIX ve MADDPG eğitimi ve değerlendirmesi (Ek A) |
| PyTorch | 2.16.0 (CPU) | Ajan ağları (Ek A) |
| PettingZoo / Gymnasium | 1.24.3 / 1.4.0 | Çok ajanlı ortam arayüzü (Ek A) |
| Docker Desktop / Docker Compose | — | Tüm servislerin tek komutla çalıştırılması |

Kullanılan araçların belgeleri Kaynakça [6]–[10]'da verilmiştir. Servis imajlarının sürümleri `.env` dosyasında sabitlenmiştir (`KAFKA_IMAGE`, `SPARK_IMAGE`, `CLICKHOUSE_IMAGE`,
`GRAFANA_IMAGE`).

## Ek A. MARL karşılaştırması (ek puan)

Eşik tabanlı kontrol, çok ajanlı pekiştirmeli öğrenme (MARL) yöntemleri MAPPO, QMIX ve MADDPG ile karşılaştırılmıştır.
Bu deney ana sistemden bağımsızdır (`experiments/marl/`): Kafka, Spark ve karar servisi kullanılmaz, SUMO doğrudan
sumo-rl [12] üzerinden çalıştırılır ve algoritmalar EPyMARL [13] çatısında eğitilir. Kurulum ve komutlar
`experiments/marl/README.md` dosyasındadır.

### A.1 Ortam ve ödül

Ağ, rota dosyaları ve SUMO seed'leri ana deneylerle aynıdır (Bölüm 3, 6). Her trafik ışığı (J1, J2, J3) bir ajandır.

- **Gözlem (kavşak başına):** aktif yeşil fazın one-hot gösterimi, en az yeşil sürenin dolup dolmadığı, gelen her şeridin
  doluluğu ve duran araç oranı (sumo-rl'ün varsayılan gözlemi).
- **Eylem:** her 5 sn'de bir sonraki yeşil fazın seçimi. Faz değişirse araya 4 sn sarı girer. Ajanlar fazı doğrudan seçer;
  eşik tabanlı sistem ise hazır planlar arasında seçim yapar.
- **Ödül:** gelen şeritlerdeki araçların birikmiş bekleme süresindeki azalma (sumo-rl `diff-waiting-time`); her ajanın
  ödülü kendi kavşağından hesaplanır.

Karşılaştırmanın adil olması için sumo-rl'ün varsayılanları ana deneylerin kurallarına eşitlenmiştir: sarı süre 4 sn
(varsayılan 2), en az yeşil süre 10 sn (5), en çok yeşil süre 60 sn (50) ve takılan araçların 300 sn sonra ışınlanması
(varsayılanda kapalı). Her senaryo için ayrı bir model, seed 11 rotalarıyla yaklaşık 150 bin adım (≈210 bölüm × 720 karar)
eğitilmiştir. Değerlendirmede son kaydedilen model seed 11, 22 ve 33 ile birer bölüm çalıştırılmış ve metrikler ana
deneylerdeki gibi SUMO tripinfo çıktısından hesaplanmıştır (Bölüm 6.3). Seed 11 modelin eğitim trafiğidir; 22 ve 33
görmediği trafiktir.

İki fark yorumlanırken dikkate alınmalıdır: (1) MARL ajanları gözlemi doğrudan simülasyondan anında alır, eşik tabanlı
sistem ise gerçek zamanlı veri hattından geçen 30 sn'lik pencerelerle çalışır (Bölüm 4.5); (2) ajanlar her 5 sn'de faz
seçerek daha ince bir kontrol yapar, eşik tabanlı sistem ise yalnızca üç hazır plan arasında geçiş yapar.

### A.2 Algoritmalar

#### A.2.1 MAPPO

MAPPO [16], tek ajanlı PPO algoritmasının çok ajanlı sürümüdür ve "merkezi eğitim, merkezi olmayan uygulama" yaklaşımını
izler: her ajan yalnızca kendi gözlemiyle faz seçer (aktör), eğitim sırasında ise değer fonksiyonu (kritik) tüm ajanların
ortak durumunu görür. Üç ajan aynı ağı paylaşır; hangi kavşak olduğu gözleme eklenen ajan kimliğiyle ayırt edilir. Ağ,
128 gizli birimli tekrarlayan (GRU) bir ağdır. Politika güncellemesi kırpılmış PPO hedefiyle (0,2) sınırlanır; bu, tek bir
güncellemenin politikayı fazla değiştirmesini önler.

MAPPO on-policy bir yöntemdir: yalnızca güncel politikanın topladığı veriyle öğrenir ve veri güncellemeden sonra atılır. Bu
nedenle her güncelleme aynı anda çalışan 4 bölümün verisiyle yapılmış ve her güncellemede veri üzerinden 4 tur geçilmiştir
(Tablo A.1). Eğitim senaryo başına 53 güncelleme (152 640 adım) sürmüş ve 4 çekirdekli bir bilgisayarda yaklaşık 12 dk
tamamlanmıştır. İlk eğitimde kayıt aralığı son güncellemeye denk gelmediği için son model kaydı 106 560. adımda kalmıştır;
kayıt aralığı 13 güncellemeye (37 440 adım) ayarlanıp eğitim tekrarlanmış ve değerlendirmede son model kullanılmıştır.

#### A.2.2 QMIX

QMIX [14] bir değer ayrıştırma yöntemidir. Her ajan yalnızca kendi gözlemiyle her faz için bir Q değeri (o fazı seçmenin
beklenen getirisi) hesaplar. Eğitim sırasında bir karıştırma ağı bu ajan değerlerini ortak bir Q değerinde birleştirir;
karıştırma ağının ağırlıkları, ortak durumu girdi alan hiperağlar tarafından üretilir. Ağırlıkların negatif olmaması
(monotonluk şartı) sayesinde her ajanın kendi Q değerini en büyükleyen faz ortak değeri de en büyükler; bu nedenle
eğitilmiş modelde her kavşak yalnızca kendi gözlemiyle karar verebilir. QMIX off-policy bir yöntemdir: geçmiş bölümlerin
saklandığı bir deneyim belleğinden öğrenir ve keşif için ε-açgözlü seçim kullanır (ε, ilk 50 000 adımda 1,0'dan 0,05'e
iner). Ajan ağı 64 gizli birimli, tekrarlayan katmanı olmayan bir ağdır; karıştırma ağının gömme boyutu 32'dir.

#### A.2.3 MADDPG

MADDPG [15] bir aktör–eleştirmen yöntemidir. Her ajanın kendi gözlemine göre faz seçen bir aktör (politika) ağı ve eğitim
sırasında tüm ajanların gözlem ve eylemlerini gören merkezi bir eleştirmeni vardır; eleştirmen yalnızca eğitimde
kullanılır. QMIX gibi off-policy'dir ve deneyim belleğinden öğrenir. Ajan ağları 128 gizli birimli tekrarlayan (GRU)
katman içerir.

QMIX ve MADDPG'de EPyMARL her bölümden sonra yalnızca bir öğrenme adımı atar; 720 kararlık bölümlerle 150 000 adım
yalnızca ~210 öğrenme adımı ederdi. Bu nedenle bölüm başına 5 öğrenme adımı atılmış (EPyMARL'da tek satırlık değişiklik,
`experiments/marl/README.md`) ve toplam ~1 050 öğrenme adımı yapılmıştır. İki algoritmanın üç senaryosu (6 koşu) aynı
anda, 14 iş parçacıklı bir dizüstü bilgisayarda yaklaşık 3 sa 50 dk'da eğitilmiştir.

### A.3 Eğitim ayarları

**Tablo A.1.** Eğitim ayarları (EPyMARL varsayılanlarından farklı olanlar `experiments/marl/train.sh` içinde gerekçeleriyle)

| Ayar | MAPPO | QMIX | MADDPG |
|---|---|---|---|
| Eğitim adımı (hedef / son model) | 150 000 / 152 640 | 150 000 / 150 480 | 150 000 / 150 480 |
| Aynı anda çalışan ortam | 4 | 1 | 1 |
| Güncelleme başına bölüm | 4 | 16 | 16 |
| Deneyim belleği (bölüm) | 4 (on-policy) | 250 | 250 |
| Bölüm başına öğrenme adımı | 1 | 5 | 5 |
| Güncelleme başına tur | 4 | — | — |
| Öğrenme oranı | 0,0003 | 0,0005 | 0,0005 |
| Ağ | GRU, 128 gizli birim | 64 gizli birim (tekrarlayan değil); karıştırma ağı 32 | GRU, 128 gizli birim |
| Model kayıt aralığı (adım) | 37 440 (13 güncelleme) | 11 520 (16 bölüm) | 11 520 (16 bölüm) |
| Eğitim süresi (senaryo başına) | ~12 dk | ~3 sa 50 dk (6 koşu aynı anda) | ~3 sa 50 dk (6 koşu aynı anda) |

### A.4 Sonuçlar

Tablo A.2'de toplam gecikme (zaman kaybı + ağa giriş gecikmesi) ve ortalama bekleme verilmiştir; tüm metrikler
`experiments/marl/results.md` dosyasındadır. Şekil A.1 aynı değerleri senaryo bazında gösterir.

**Tablo A.2.** Sabit, eşik tabanlı ve MARL kontrol: toplam gecikme ve bekleme (sn; seed 11, 22, 33 ortalaması ± std;
parantez içinde sabit plana göre toplam gecikmedeki iyileşme, pozitif = daha iyi)

| Senaryo | Metrik | Sabit | Eşik tabanlı | MAPPO | QMIX | MADDPG |
|---|---|---|---|---|---|---|
| normal | Toplam gecikme | 57,27 ± 3,21 | 56,95 ± 3,09 (+0,5) | 62,38 ± 1,55 (−8,9) | 59,42 ± 4,71 (−3,8) | 177,91 ± 62,81 (−210,7) |
| | Bekleme | 33,42 ± 2,28 | 33,20 ± 2,23 | 36,79 ± 1,89 | 32,31 ± 5,62 | 153,20 ± 62,32 |
| main-surge | Toplam gecikme | 206,62 ± 43,28 | 169,23 ± 26,32 (+18,1) | **137,58 ± 49,90 (+33,4)** | 206,65 ± 21,72 (0,0) | 197,75 ± 63,14 (+4,3) |
| | Bekleme | 151,90 ± 32,32 | 128,40 ± 22,75 | **94,01 ± 36,89** | 153,64 ± 16,92 | 157,61 ± 56,35 |
| side-inflow | Toplam gecikme | 77,81 ± 22,13 | 61,03 ± 7,72 (+21,6) | 50,42 ± 1,12 (+35,2) | **36,49 ± 0,28 (+53,1)** | 108,25 ± 90,70 (−39,1) |
| | Bekleme | 51,07 ± 17,05 | 37,87 ± 5,76 | 28,62 ± 0,86 | **14,99 ± 0,24** | 70,64 ± 61,44 |

![Şekil A.1](figures/marl_comparison.png)

**Şekil A.1.** Senaryo bazında toplam gecikme ve ortalama bekleme (seed 11, 22, 33 ortalaması; hata çubukları std)

Yoğun senaryolarda en büyük iyileşmeyi MARL yöntemleri sağlamıştır: main-surge'de MAPPO (toplam gecikmede %33,4),
side-inflow'da QMIX (%53,1; ortalama beklemede %70,6). Throughput tüm yöntemlerde birbirine yakındır (talep kapasitenin
altında, Bölüm 7.1); yalnızca MADDPG normal senaryoda daha az aracı yolculuğunu bitirmiştir (270 ± 14 araç/sa, diğerlerinde
~290).

### A.5 Tartışma

**Tek bir en iyi yöntem yoktur.** Her MARL yöntemi en az bir senaryoda sabit planın gerisinde ya da onunla aynı
kalmıştır: MAPPO normal senaryoda %8,9, QMIX %3,8 kötüdür; QMIX main-surge'de sabit planla aynı sonucu vermiştir. Eşik
tabanlı kontrol ise ortalamada hiçbir senaryoda sabit plandan kötü sonuç vermemiş (tek tek koşularda en kötü durum
main-surge seed 22: beklemede %7,4 kötü; Tablo 7.2), yoğun senaryolarda %18–22 iyileşme sağlamıştır.
Kural tabanlı yöntemin zayıf yanı kazancın büyüklüğü, güçlü yanı güvenilirliğidir: eğitim gerektirmez, her kararı bir eşik
ve gerekçeyle açıklanabilir ve trafik seyrekken gereksiz müdahale yapmaz.

**Genelleme.** Modeller yalnızca seed 11 trafiğiyle eğitilmiştir. QMIX'in side-inflow sonuçları üç seed'de neredeyse
aynıdır (toplam gecikme 36,49 ± 0,28 sn): öğrenilen politika görmediği talebe de uygulanabilmiştir. MADDPG'de ve
main-surge'de MAPPO'da ise seed'ler arası sapma büyüktür; bu yöntemlerin sonucu talebe daha duyarlıdır.

**Ödül ile hedef metrik arasındaki fark.** QMIX'in main-surge eğitiminde test ödülü belirgin biçimde iyileşmesine rağmen
(−254'ten −9'a) değerlendirmedeki toplam gecikme sabit planla aynı kalmıştır. Ödül, her kavşağın kendi şeritlerindeki
beklemedeki değişimi ölçer (A.1); ağa giremeden kuyrukta bekleyen araçları (ağa giriş gecikmesi) ve ana aks boyunca
kavşaklar arası eşgüdümü doğrudan ölçmez. main-surge'deki gecikmenin önemli bir kısmı bu iki kaynaktan gelir (Bölüm
7.1). Ağ genelindeki toplam gecikmeyi doğrudan ölçen bir ödül bu farkı azaltabilir.

**MADDPG'nin kararsızlığı.** MADDPG'nin eğitim eğrisi dalgalı olmuş ve değerlendirmede normal senaryoda bile sabit planın
çok gerisinde kalmıştır (ortalama bekleme 153,20 sn; sabitte 33,42 sn). MADDPG sürekli eylemler için geliştirilmiş bir
yöntemdir; ayrık faz seçimine uyarlanması ve merkezi eleştirmenin kısa eğitimde kararlı hale gelmemesi bu sonucu
açıklayabilir.

**Sınırlılıklar.** Her model tek bir eğitim seed'iyle ve hiperparametre ayarı yapılmadan, sınırlı bir bütçeyle (~150 000
adım) eğitilmiştir; sonuçlar bu yöntemlerin ulaşabileceği performansın alt sınırı olarak görülmelidir. Ayrıca A.1'de
belirtildiği gibi MARL ajanları gözlemi gecikmesiz alır ve fazları her 5 sn'de seçer; eşik tabanlı sistem ise uçtan uca
~11,5 sn (yaklaşık 57 simülasyon sn) gecikmeli veri hattı üzerinden, hazır planlar arasında karar verir (Bölüm 7.3).
MARL'ın avantajının bir kısmı bu farklardan kaynaklanır; aynı ajanlar veri hattına bağlansaydı kazanç azalabilirdi.

## Kaynakça

1. Yazılım Geliştirme – I Dersi, 2. Proje Dosyası: Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi, 2026.
2. P. A. Lopez, M. Behrisch, L. Bieker-Walz, J. Erdmann, Y.-P. Flötteröd, R. Hilbrich, L. Lücken, J. Rummel, P. Wagner,
   E. Wießner, "Microscopic Traffic Simulation using SUMO," *IEEE Intelligent Transportation Systems Conference (ITSC)*, 2018.
3. F. V. Webster, "Traffic Signal Settings," *Road Research Technical Paper No. 39*, Road Research Laboratory, Londra, 1958.
4. J. Kreps, N. Narkhede, J. Rao, "Kafka: a Distributed Messaging System for Log Processing," *NetDB Workshop*, 2011.
5. M. Armbrust ve diğ., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark,"
   *ACM SIGMOD*, 2018.
6. SUMO belgeleri: https://sumo.dlr.de/docs/
7. Apache Kafka belgeleri: https://kafka.apache.org/documentation/
8. Apache Spark Structured Streaming programlama kılavuzu: https://spark.apache.org/docs/3.5.5/structured-streaming-programming-guide.html
9. ClickHouse belgeleri: https://clickhouse.com/docs
10. Grafana belgeleri: https://grafana.com/docs/grafana/latest/
11. OpenStreetMap katkıda bulunanlar, OpenStreetMap, https://www.openstreetmap.org (ODbL)
12. L. N. Alegre, "SUMO-RL," GitHub deposu, 2019. https://github.com/LucasAlegre/sumo-rl
13. G. Papoudakis, F. Christianos, L. Schäfer, S. V. Albrecht, "Benchmarking Multi-Agent Deep Reinforcement Learning
    Algorithms in Cooperative Tasks," *NeurIPS Datasets and Benchmarks Track*, 2021.
14. T. Rashid, M. Samvelyan, C. Schroeder de Witt, G. Farquhar, J. Foerster, S. Whiteson, "QMIX: Monotonic Value Function
    Factorisation for Deep Multi-Agent Reinforcement Learning," *ICML*, 2018.
15. R. Lowe, Y. Wu, A. Tamar, J. Harb, P. Abbeel, I. Mordatch, "Multi-Agent Actor-Critic for Mixed Cooperative-Competitive
    Environments," *NeurIPS*, 2017.
16. C. Yu, A. Velu, E. Vinitsky, J. Gao, Y. Wang, A. Bayen, Y. Wu, "The Surprising Effectiveness of PPO in Cooperative
    Multi-Agent Games," *NeurIPS Datasets and Benchmarks Track*, 2022.
