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

- 150–200 kelime: problem, yöntem (SUMO → Kafka → Spark → karar servisi → SUMO), ana sonuç (sabit / adaptif % değişim), gecikme.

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
yakın kavşaklarda bir kavşakta oluşan kuyruk komşu kavşağın yaklaşımına kadar uzanabilir. Bu yapı, proje dokümanındaki
"trafik akışı açısından birbirini etkileyen en az üç bağlantılı sinyalize kavşak" şartını karşılar.

**Tablo 2.1.** Kavşaklar (batıdan doğuya)

| Kısa ad | Konum | Yaklaşık konum (enlem, boylam) | Yaklaşımlar |
|---|---|---|---|
| J1 | Atatürk Bulvarı merkez kavşağı | 40.08011, 29.50982 | Ana aks: Nuri Doğrul Cd. (J2 yönünden). Yan yollar: İstiklal Cd., Hekimzade Sk., Ahmet Akyollu Cd. |
| J2 | Nuri Doğrul Cd. – Yenişehir Cd. – Ankara Cd. | 40.07990, 29.51424 | Ana aks: Nuri Doğrul Cd. (iki yön). Güney kolu servis yolu olduğu için yan yol fazı yoktur. |
| J3 | Ankara Cd. – Mesudiye Cd. | 40.07985, 29.51715 | Ana aks: Nuri Doğrul Cd. (doğuya), Ankara Cd. (batıya). Yan yollar: Aygen Sk., Mesudiye Cd., Osmanbey Cd. |

Kavşaklar arası yaklaşık mesafe J1 → J2 ≈ 380 m, J2 → J3 ≈ 250 m'dir. Harita alanı (bbox: batı 29.5073, güney 40.0776,
doğu 29.5197, kuzey 40.0823) yaklaşık 1 km × 520 m'dir; yoğun senaryolarda kuyrukların ağ dışına taşmaması için her
kavşağın dış kollarında en az ~200 m pay bırakılmıştır.

Harita verisi OpenStreetMap'ten (© OpenStreetMap katkıda bulunanlar, ODbL) 29.11.2026 tarihinde indirilmiş ve
`sim/network/inegol.osm` olarak depoya eklenmiştir. Gerçek trafik sayım verisi kullanılmamıştır; trafik talebi sentetik ve
tekrarlanabilir biçimde üretilmiştir (Bölüm 3.3). Kavşakların SUMO trafik ışığı kimlikleri ve dedektörleri
`config/network.yaml` dosyasında, konum ayrıntıları `docs/location.md` dosyasında yer alır.

J2'nin farklı bir rolü vardır: güney kolu bir servis yolu olduğundan kavşakta yan yol için ayrı bir faz bulunmaz. Bu
nedenle J2 için yalnızca ana aks planı (`main-long-green`) tanımlanmıştır ve kavşak, J1 ile J3 arasında ana aks akışını
taşıyan bir bağlantı kavşağı işlevi görür.

## 3. Veri / senaryo hazırlama süreci

- OSM → netconvert, sinyal planları (sabit plan, Webster), E2 dedektörleri ve yaklaşım yönleri (main/side).
- Senaryolar: normal, main-surge (ana aks ani talep), side-inflow (yan yol katılımı); temel trafik her senaryoda aynı, seed'ler 11/22/33.
- Alternatif planlar (`main-long-green`, `side-priority`) ve sağlama testi (plan tüm koşu boyunca sabit).
- Kaynak: `config/scenarios.yaml`, `sim/scenarios/generate_routes.py`, `sim/network/make_alt_plans.py`.

## 4. Yazılım mimarisi ve veri akışı

Sistem, birbirinden bağımsız servislerden oluşan ve Docker Compose ile tek komutla (`docker compose up -d`) başlatılan
bir akış mimarisidir (Şekil 4.1). Servisler birbirleriyle yalnızca Apache Kafka üzerinden haberleşir; her servisin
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
| Analiz katmanı | Spark Structured Streaming 3.5 | Kavşak bazında pencere göstergeleri ve yoğunluk düzeyi |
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

- Düzeyler (low/medium/high): doluluk, kuyruk, bekleme eşikleri; `combine: max` (`config/thresholds.yaml` → `levels`).
- Karar kuralları: N ardışık pencere, düzeye göre hysteresis, minimum kontrol aralığı, yön → plan eşlemesi (contracts Bölüm 9).
- Kalibrasyon: giriş `high` → `medium` gerekçesi ve ölçümleri (contracts Bölüm 9, v1.7).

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

**Tablo 7.1.** Trafik metrikleri (her senaryo için; seed ortalaması ± std)

| Metrik | Sabit | Adaptif | % değişim |
|---|---|---|---|
| Ortalama bekleme (sn) | | | |
| Ortalama kuyruk (araç) | | | |
| Ortalama seyahat süresi (sn) | | | |
| Throughput (araç/sa) | | | |
| Ortalama hız (m/s) | | | |
| Ortalama duruş sayısı | | | |

**Tablo 7.2.** Sistem metrikleri

| Metrik | Değer |
|---|---|
| Uçtan uca gecikme t3 − t0 (ortalama / p95) | |
| Spark gecikmesi t1 − t0 (ortalama / p95) | |
| İşlenen kayıt/sn | |
| Kayıp mesaj / eksik pencere oranı | |

**Tablo 7.3.** Kontrol kararları: senaryo başına plan değişikliği sayısı ve ilk karar anı.

- **Şekil 7.1:** senaryo bazında çubuk grafikler (sabit / adaptif, hata çubukları = std).
- **Şekil 7.2:** kuyruk – zaman grafiği, plan değişim anları işaretli (ör. main-surge J3, side-inflow J1).
- **Şekil 7.3:** uçtan uca gecikme dağılımı.
- **Şekil 7.4:** Grafana canlı izleme ekranı (destekleyici; sonuçların yerine geçmez).

## 8. Tartışma

- Sınırlılıklar: J2'de yan yol planı yok; döngü sonunda uygulama gecikmesi (uçtan uca ~9 sn'nin çoğu); yön değişiminde önce
  sabit plana dönüş (contracts Bölüm 9); side-inflow'da yoğun plana tekrar giriş; ortalama doluluğun boş yaklaşımlarla düşmesi
  (`max_approach_occupancy_pct`).
- Gecikmenin etkisi: pencere + watermark + döngü sonu; `SIM_SPEED` ve donanımın gecikmeye etkisi.
- Gelecek çalışma: yön değişimi kuralı, kavşaklar arası koordinasyon (yeşil dalga), öğrenen kontrol (MARL eki).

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
| Python | 3.11 (servisler), 3.10+ (deney ve analiz betikleri) | Sim runner, karar servisi, betikler |
| confluent-kafka | — | Sim runner ve karar servisi Kafka istemcisi |
| kafka-python | 2.0.2 | Spark ilerleme bilgisinin (`spark.progress`) Kafka'ya yazılması |
| PyYAML | 6.0.2 | Yapılandırma dosyalarının okunması |
| matplotlib | 3.11 | Sonuç grafikleri (`experiments/analyze.py`) |
| Docker Desktop / Docker Compose | — | Tüm servislerin tek komutla çalıştırılması |

Servis imajlarının sürümleri `.env` dosyasında sabitlenmiştir (`KAFKA_IMAGE`, `SPARK_IMAGE`, `CLICKHOUSE_IMAGE`,
`GRAFANA_IMAGE`).

## Ek A. MARL karşılaştırması (ek puan)

- Ortam (sumo-rl / PettingZoo), gözlem, eylem, ödül; MAPPO (A), QMIX ve MADDPG (B).
- Aynı ağ, rota ve seed'lerle değerlendirme; tablo: Sabit / Eşik tabanlı / MAPPO / QMIX / MADDPG.

## Kaynakça

- Proje dokümanı, SUMO / Kafka / Spark / ClickHouse belgeleri, kullanılan makaleler.