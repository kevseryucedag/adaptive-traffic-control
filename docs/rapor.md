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

- **Şekil 1:** mimari ve veri akışı çizimi (`docs/architecture.png`, ekip tarafından çizildi).
- Bileşenler: SUMO + producer (TraCI) → Kafka (`traffic.raw`) → Spark Structured Streaming (30 sn tumbling, watermark 2 sn) →
  `traffic.metrics` → karar servisi → `signal.commands` → sim runner (döngü sonunda `setProgram`) → `signal.applied`;
  ClickHouse (Kafka Engine) ve Grafana (provisioning).
- Zaman damgaları t0–t3 ve gecikme tanımları (docs/contracts.md Bölüm 5, 11); koşu izolasyonu ve koşu sonu işareti.
- Tek komutla çalıştırma (`docker compose up -d`), deney koşturucu (`experiments/run_matrix.py`).
- Entegrasyon ölçümü ve watermark / `SIM_SPEED` kararı (contracts Bölüm 2 tablosu).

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
