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

- Sabit zamanlı sinyallerin değişen talebe uyum sağlayamaması; adaptif kontrolün amacı.
- Projenin hedefi: gerçek bir koridorda gerçek zamanlı veri akışıyla eşik tabanlı adaptif kontrol ve sabit zamanlı kontrolle karşılaştırma.

## 2. Seçilen gerçek konum

- Koridor, üç kavşak (J1, J2, J3), harita (OSM kaynağı ve tarihi), kavşakların rolü; J2'de yan yol fazı olmaması.
- Kaynak: `docs/location.md`, `config/network.yaml`.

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

- Matris: 3 senaryo × 2 kontrol (fixed / adaptive) × 3 seed = 18 koşu; her koşu 3600 sim sn, `SIM_SPEED` = 5.
- Adil karşılaştırma: aynı ağ, rota dosyası, süre ve başlangıç koşulu; her koşuda Spark yeniden başlatılır (koşu izolasyonu).
- Trafik metrikleri SUMO tripinfo'dan (`--tripinfo-output.write-unfinished true`, `experiments/tripinfo.py`);
  sistem metrikleri ClickHouse'tan (`latency`, `window_continuity`, `raw_continuity`, `spark_progress`).
- Metrikler (Bölüm 8): bekleme, kuyruk, seyahat süresi, throughput, ortalama hız, duruş sayısı; uçtan uca gecikme (ortalama, p95),
  işlenen kayıt/sn, süreklilik.
- Karşılaştırma: seed ortalaması ± std; % değişim = (sabit − adaptif) / sabit × 100 (yüksek-iyi metriklerde işaret ters).
- Deney ortamı: donanım, Docker kaynakları; koşular prizde ve en yüksek güç modunda (pille Spark gecikmesi ~2 kat artar).

## 7. Sonuçlar

**Tablo 1 — Trafik metrikleri** (her senaryo için; seed ortalaması ± std)

| Metrik | Sabit | Adaptif | % değişim |
|---|---|---|---|
| Ortalama bekleme (sn) | | | |
| Ortalama kuyruk (araç) | | | |
| Ortalama seyahat süresi (sn) | | | |
| Throughput (araç/sa) | | | |
| Ortalama hız (m/s) | | | |
| Ortalama duruş sayısı | | | |

**Tablo 2 — Sistem metrikleri**

| Metrik | Değer |
|---|---|
| Uçtan uca gecikme t3 − t0 (ortalama / p95) | |
| Spark gecikmesi t1 − t0 (ortalama / p95) | |
| İşlenen kayıt/sn | |
| Kayıp mesaj / eksik pencere oranı | |

**Tablo 3 — Kontrol kararları:** senaryo başına plan değişikliği sayısı ve ilk karar anı.

- **Şekil 2:** senaryo bazında çubuk grafikler (sabit / adaptif, hata çubukları = std).
- **Şekil 3:** kuyruk – zaman grafiği, plan değişim anları işaretli (ör. main-surge J3, side-inflow J1).
- **Şekil 4:** uçtan uca gecikme dağılımı.
- **Şekil 5:** Grafana canlı izleme ekranı (destekleyici; sonuçların yerine geçmez).

## 8. Tartışma

- Sınırlılıklar: J2'de yan yol planı yok; döngü sonunda uygulama gecikmesi (uçtan uca ~9 sn'nin çoğu); yön değişiminde önce
  sabit plana dönüş (contracts Bölüm 9); side-inflow'da yoğun plana tekrar giriş; ortalama doluluğun boş yaklaşımlarla düşmesi
  (`max_approach_occupancy_pct`).
- Gecikmenin etkisi: pencere + watermark + döngü sonu; `SIM_SPEED` ve donanımın gecikmeye etkisi.
- Gelecek çalışma: yön değişimi kuralı, kavşaklar arası koordinasyon (yeşil dalga), öğrenen kontrol (MARL eki).

## 9. Kullanılan harita, veri kaynağı ve üçüncü taraf kütüphaneler

| Kaynak / kütüphane | Sürüm | Kullanım |
|---|---|---|
| OpenStreetMap | (indirme tarihi) | Yol ağı |
| SUMO / TraCI | 1.28.0 | Trafik simülasyonu |
| Apache Kafka | 3.9.1 | Mesajlaşma |
| Apache Spark (Structured Streaming) | 3.5.5 | Pencere analizi |
| ClickHouse | 25.8 | Zaman serisi depolama |
| Grafana (+ ClickHouse eklentisi) | 12.2.0 | Görselleştirme |
| confluent-kafka, kafka-python, PyYAML, matplotlib | | Python istemcileri, analiz |
| Docker / Docker Compose | | Çalıştırma ortamı |

## Ek A. MARL karşılaştırması (ek puan)

- Ortam (sumo-rl / PettingZoo), gözlem, eylem, ödül; MAPPO (A), QMIX ve MADDPG (B).
- Aynı ağ, rota ve seed'lerle değerlendirme; tablo: Sabit / Eşik tabanlı / MAPPO / QMIX / MADDPG.

## Kaynakça

- Proje dokümanı, SUMO / Kafka / Spark / ClickHouse belgeleri, kullanılan makaleler.
