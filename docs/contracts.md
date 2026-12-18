# Arayüz Sözleşmesi (contracts.md)

> **Durum:** v1.8 — ekip tarafından onaylandı.
> v1.1 değişikliği: işlenen kayıt/saniye ölçümü için `spark.progress` topic'i ve `spark_progress` tablosu (Bölüm 4, 12, 13).
> v1.2 değişikliği: veri akışının sürekliliği ve Spark gecikmesi için `raw_continuity` ve `window_continuity` görünümleri (Bölüm 12, 13).
> v1.3 değişikliği: koşunun son pencerelerinin de yazılması için koşu sonu işareti; koşu süresi (Bölüm 6).
> v1.4 değişikliği: watermark 10 → 2 sn; `SIM_SPEED` = 5 entegrasyon ölçümüyle kesinleşti (Bölüm 2).
> v1.5 değişikliği: en dolu yaklaşım göstergesi `max_approach_occupancy_pct`, `max_approach`, `max_approach_detector` (Bölüm 7, 8).
> v1.6 değişikliği: karar kuralları düzeye göre hysteresis ile kesinleşti; karar servisi kontrol türünü `run_id`'den okur; `run_ended` hatası (Bölüm 9, 10, 11).
> v1.7 değişikliği: kalibrasyon — giriş düzeyi `high` → `medium` (ve üstü); kalibrasyon ölçümleri (Bölüm 9).
> v1.8 değişikliği: SUMO `tripinfo`/`summary` çıktıları koşu başına sim runner tarafından yazılır (Bölüm 13).
> Bu dosyadaki bir değişiklik yalnızca PR ile ve iki kişinin onayıyla yapılır; değişiklikte sürüm numarası artırılır.

Bu doküman, servislerin Kafka üzerinden birbirine gönderdiği mesajların biçimini sabitler.
Producer, Spark, karar servisi, sim runner ve ClickHouse bu sözleşmeye göre yazılır.

---

## 1. Genel kurallar

| Kural | Değer |
|---|---|
| Mesaj biçimi | JSON, UTF-8, tek satır |
| Kafka mesaj anahtarı | `junction_id` (aynı kavşağın mesajları aynı partition'da, sıra korunur) |
| Gerçek zaman damgaları | `t0`, `t1`, `t2`, `t3` → **epoch milisaniye, UTC** (int) |
| Simülasyon zamanı | `sim_time` → SUMO saati, **saniye** (float) |
| Birimler | Alan adında yazılır: `_s` saniye, `_ms` milisaniye, `_mps` m/s, `_pct` yüzde (0–100), `_m` metre, `_veh` araç |
| Ölçüm yoksa | Alan `null` olur (ör. dedektörde araç yokken ortalama hız). `0` ile karıştırılmaz. |
| `run_id` | `<senaryo>_s<seed>_<kontrol>_<başlangıç>` → ör. `normal_s11_adaptive_20261209T1430` |
| Senaryo adları | Alt çizgi (`_`) içermez; gerekirse tire kullanılır (ör. `side-inflow`) |
| Koşu bilgileri | Analizde senaryo, tohum ve kontrol türü `run_id`'den ayrıştırılmaz, `runs` tablosundan okunur |
| Kontrol türü | `.env` → `CONTROL_MODE`: `fixed` (sabit zamanlı) veya `adaptive` (eşik tabanlı) |
| Topic adları | `.env` dosyasından okunur (`TOPIC_*`), kodda yazılmaz |

---

## 2. Zaman modeli

| Konu | Karar |
|---|---|
| Spark pencereleri | **`sim_time`** (event time) üzerinden; **30 sn tumbling, watermark 2 sn** (`config/thresholds.yaml` → `window`) |
| Simülasyon hızı | `.env` → `SIM_SPEED` (gerçek zamanın kaç katı). **5** (8 Aralık entegrasyon ölçümüyle seçildi, aşağıdaki tablo) |
| Uçtan uca gecikme | Gerçek saatle: `t3 − t0` (ms) |
| Simülasyon gecikmesi | Kararın SUMO'ya kaç **simülasyon saniyesi** geç ulaştığı (Bölüm 11) |

Not: 10× hızda 2–3 sn'lik Spark gecikmesi ≈ 20–30 simülasyon saniyesi, yani yaklaşık bir pencere eder.
Bu yüzden `SIM_SPEED` ölçülen gecikmeye göre seçilir.

**Entegrasyon ölçümü (8 Aralık, normal_seed11, 900 sn, Docker):** Spark gecikmesi = `t1 − t0_max`
(`window_continuity.spark_ms`), 90 pencere. Ölçüt: gecikme × `SIM_SPEED` < 15 simülasyon saniyesi
(yarım pencere) ve eksik pencere yok.

| Deneme | Watermark | `SIM_SPEED` | p50 | p95 | En kötü | En kötü (sim. sn) | Eksik pencere | Sonuç |
|---|---|---|---|---|---|---|---|---|
| A | 10 sn | 5 | 4,03 sn | 4,26 sn | 4,31 sn | 21,5 | 0 | ✗ |
| **B** | **2 sn** | **5** | **2,27 sn** | **2,54 sn** | **2,63 sn** | **13,1** | **0** | **✓ seçildi** |
| C | 2 sn | 10 | 2,03 sn | 2,58 sn | 2,62 sn | 26,2 | 0 | ✗ |

Gecikmenin büyük kısmı gerçek zamanda sabittir (trigger 1 sn + mikro-batch işleme); hız arttıkça simülasyon
saniyesi cinsinden büyür.

### Koşu izolasyonu

Spark'ın watermark'ı sorgu boyunca yalnızca ileri gider. Her koşuda `sim_time` 0'dan başladığı için,
aynı Spark sorgusu ikinci koşunun verisini "geç gelmiş" sayıp atar. Bu nedenle:

1. **Her koşu için Spark işi yeniden başlatılır** ve checkpoint klasörü koşuya özeldir: `CHECKPOINT_DIR/<run_id>`.
2. Spark Kafka'yı `startingOffsets=latest` ile okur ve **producer'dan önce** hazır olur.
3. Sıralama deney koşturucu (`experiments/`) tarafından yönetilir: Spark başlat → hazır olmasını bekle → sim runner başlat → koşu bitince Spark'ı durdur.

Not: "olay zamanı = koşu başlangıcı + sim_time" çözümü kullanılmaz. SUMO gerçek zamandan hızlı koştuğu için
bir koşu olay zamanını gerçek süresinden fazla ilerletir; sonraki koşunun olay zamanı yine geride kalır.

**Tekrarlanabilirlik:** Sabit zamanlı koşular aynı tohumla birebir aynı sonucu verir.
Adaptif koşularda kararın SUMO'ya ulaştığı an Kafka/Spark'ın anlık hızına bağlı olduğu için
aynı tohumla küçük farklar oluşabilir. Bu nedenle sonuçlar 3 tohumun ortalaması (± std) olarak raporlanır.

---

## 3. Kontrol modları

| | `fixed` | `adaptive` |
|---|---|---|
| Sim runner → `traffic.raw` | Çalışır | Çalışır |
| Spark → `traffic.metrics` | Çalışır | Çalışır |
| Karar servisi → `signal.commands` | **Komut yayınlamaz** | Eşik kurallarına göre yayınlar |
| Sim runner komut uygular mı | **Hayır, gelen komutları yok sayar** (güvenlik) | Evet (Bölüm 10) |

Sabit modda da veri akışı tam çalışır; böylece iki modda süreklilik ve kayıt/saniye ölçümleri karşılaştırılabilir.

---

## 4. Topic'ler

| Topic (`.env`) | Varsayılan ad | Üreten | Tüketen | Partition |
|---|---|---|---|---|
| `TOPIC_RAW` | `traffic.raw` | sumo-producer (sim runner) | spark-streaming, ClickHouse | 3 |
| `TOPIC_METRICS` | `traffic.metrics` | spark-streaming | decision-service, ClickHouse | 3 |
| `TOPIC_COMMANDS` | `signal.commands` | decision-service | sumo-producer (sim runner), ClickHouse | 1 |
| `TOPIC_APPLIED` | `signal.applied` | sumo-producer (sim runner) | ClickHouse | 1 |
| `TOPIC_SPARK_PROGRESS` | `spark.progress` | spark-streaming | ClickHouse | 1 |

`signal.applied` gecikme ölçümünün bitiş noktasıdır (t3). Sim runner yalnızca Kafka'ya yazar; ClickHouse'a doğrudan bağlanmaz.

---

## 5. Kavşaklar, dedektörler ve sinyal planları

Kaynak: `config/network.yaml`. Kod ID'leri bu dosyadan okur.

| `junction_id` | Konum | Dedektörler | Alternatif planlar |
|---|---|---|---|
| `J1` | Atatürk Bulvarı merkez kavşağı | `e2_J1_1` … `e2_J1_4` | `main-long-green`, `side-priority` |
| `J2` | Nuri Doğrul Cd. – Yenişehir Cd. – Ankara Cd. | `e2_J2_1`, `e2_J2_2` | `main-long-green` |
| `J3` | Ankara Cd. – Mesudiye Cd. | `e2_J3_1` … `e2_J3_5` | `main-long-green`, `side-priority` |

Her kavşağın sabit zamanlı (baseline) programı: `fixed` (Webster yöntemi).

**Dedektör yönleri:** `network.yaml`'da her dedektör için yön belirtilir: `main` (ana aks: Nuri Doğrul – Ankara Cd.) veya `side` (yan yol).
Biçim:

```yaml
detectors:
  - { id: e2_J1_1, approach: side }
  - { id: e2_J1_4, approach: main }
```

Not (J2): Güney kolu servis/bisiklet yolu olduğundan ve Yenişehir trafiği J2'ye doğu kolundan katıldığından,
J2'de yalnızca ana aks yaklaşımlarına dedektör yerleştirilmiştir. J2'nin yan yol fazı yoktur; bu nedenle J2'de
`side-priority` planı bulunmaz.

---

## 6. `traffic.raw` (sim runner → Spark)

**Sıklık:** her dedektör için, simülasyonun her 1 saniyesinde bir kayıt.

**Koşu süresi:** Sim runner `config/scenarios.yaml` → `duration_s` (3600) saniyesine gelince durur; bitiş saniyesi
gönderilmez. Kayıtlar `sim_time` = 1 … 3599 aralığındadır, böylece son pencere de tam 30 sn olur. (TraCI ile SUMO
`.sumocfg`'deki bitiş süresinde kendiliğinden durmaz; her koşunun aynı sürede bitmesi bu kuralla sağlanır,
proje dokümanı Bölüm 7.)

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `run_id` | string | — | Koşu kimliği |
| `seq` | int | — | Producer'ın koşu içinde her mesaja verdiği artan sıra numarası (1'den başlar) |
| `junction_id` | string | — | `J1`, `J2`, `J3` |
| `detector_id` | string | — | E2 dedektör ID'si |
| `approach` | string | — | `main` / `side` (`network.yaml`'dan) |
| `sim_time` | float | s | SUMO saati (event time) |
| `t0` | int | epoch ms | Kaydın üretildiği gerçek an |
| `active_program` | string | — | Kavşağın o anki sinyal programı (`fixed`, `main-long-green`, `side-priority`) |
| `tl_phase` | int | — | O anki faz indeksi |
| `vehicle_count` | int | araç | Dedektördeki araç sayısı |
| `halting_veh` | int | araç | Dedektörde duran araç sayısı (hız < 0,1 m/s) |
| `jam_length_m` | float | m | Dedektördeki kuyruk uzunluğu |
| `occupancy_pct` | float | % | Dedektör doluluğu (0–100) |
| `mean_speed_mps` | float \| null | m/s | Ortalama hız; araç yoksa `null` |
| `wait_s` | float \| null | s | Dedektördeki araçların **anlık kesintisiz duruş** ortalaması (`getWaitingTime`); araç yoksa `null` |
| `accum_wait_s` | float \| null | s | Dedektördeki araçların **birikmiş bekleme** ortalaması (`getAccumulatedWaitingTime`); araç yoksa `null` |

Örnek:
```json
{"run_id": "normal_s11_adaptive_20261209T1430", "seq": 4821, "junction_id": "J1", "detector_id": "e2_J1_1", "approach": "side", "sim_time": 438.0, "t0": 1796500000123, "active_program": "fixed", "tl_phase": 2, "vehicle_count": 4, "halting_veh": 3, "jam_length_m": 21.5, "occupancy_pct": 18.4, "mean_speed_mps": 1.2, "wait_s": 14.0, "accum_wait_s": 22.5}
```

### Koşu sonu işareti

Spark bir pencereyi, olay zamanı pencere bitişi + watermark kadar ilerleyince kapatır. Koşu bitince veri
kesildiği için son pencereler (son ~40 simülasyon saniyesi) hiç kapanmaz. Bu yüzden sim runner koşu bitince
`traffic.raw`'a **tek bir** işaret kaydı gönderir:

| Alan | Değer |
|---|---|
| `run_id` | `""` (boş) |
| `junction_id`, `detector_id` | `"__eos__"` |
| `sim_time` | son simülasyon saniyesi + 1000 (pencere + watermark'tan büyük) |
| `t0` | gönderim anı (epoch ms) |
| `end_of_run` | biten koşunun `run_id`'si (bilgi amaçlı) |

- **Spark:** `run_id` filtresi watermark'tan **sonra** uygulanır; işaret watermark'ı ilerletip son pencereleri
  kapatır, hesaplara girmeden atılır.
- **ClickHouse:** `run_id` boş kayıtları zaten almaz (`WHERE run_id != ''`); süreklilik görünümleri etkilenmez.
- Koşu izolasyonu (Bölüm 2) sayesinde işaret sonraki koşuyu etkilemez: her koşuda Spark yeniden başlatılır.

```json
{"run_id": "", "junction_id": "__eos__", "detector_id": "__eos__", "sim_time": 4600.0, "t0": 1796500900000, "end_of_run": "normal_s11_adaptive_20261209T1430"}
```

---

## 7. Spark'ın hesaplama kuralları (`traffic.raw` → `traffic.metrics`)

Her kavşak ve her pencere için:

| Gösterge | Hesap |
|---|---|
| `avg_queue_veh` | Her simülasyon saniyesinde kavşağın dedektörlerindeki `halting_veh` toplamı → pencere ortalaması |
| `max_queue_veh` | Aynı toplamın pencere içindeki en büyük değeri |
| `avg_wait_s` | `wait_s` değerlerinin araç sayısıyla ağırlıklı ortalaması |
| `avg_accum_wait_s` | `accum_wait_s` için aynı hesap |
| `avg_speed_mps` | `mean_speed_mps` değerlerinin araç sayısıyla ağırlıklı ortalaması; hiç araç yoksa `null` |
| `avg_occupancy_pct` | Kavşağın tüm dedektörlerinin doluluk ortalaması |
| `main_occupancy_pct` | Yalnızca `approach=main` dedektörlerin doluluk ortalaması |
| `side_occupancy_pct` | Yalnızca `approach=side` dedektörlerin doluluk ortalaması; kavşakta yan dedektör yoksa `null` |
| `max_approach_occupancy_pct` | Her dedektörün pencere boyunca ortalama doluluğu → en büyüğü (en dolu yaklaşım) |
| `max_approach`, `max_approach_detector` | En dolu yaklaşımın yönü (`main` / `side`) ve dedektör ID'si |
| `level` | `config/thresholds.yaml` → `levels` eşiklerine göre `low` / `medium` / `high` |

Spark yalnızca düzeyi hesaplar; plan değiştirme kararı vermez (analiz ve kontrol ayrı).

`level` hesabında bekleme için `wait_s` mı `accum_wait_s` mı kullanılacağı `thresholds.yaml`'da tek bir ayarla seçilir.
Varsayılan `wait_s`; son seçim Hafta 3 kalibrasyonunda yapılır.

---

## 8. `traffic.metrics` (Spark → karar servisi)

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `run_id` | string | — | |
| `junction_id` | string | — | |
| `window_start` | float | s (sim) | Pencere başlangıcı |
| `window_end` | float | s (sim) | Pencere bitişi |
| `avg_queue_veh` | float | araç | |
| `max_queue_veh` | int | araç | |
| `avg_wait_s` | float \| null | s | |
| `avg_accum_wait_s` | float \| null | s | |
| `avg_speed_mps` | float \| null | m/s | |
| `avg_occupancy_pct` | float | % | |
| `main_occupancy_pct` | float | % | Ana aks dedektörleri |
| `side_occupancy_pct` | float \| null | % | Yan yol dedektörleri; yoksa `null` |
| `max_approach_occupancy_pct` | float \| null | % | En dolu yaklaşımın (dedektörün) pencere ortalaması doluluğu |
| `max_approach` | string | — | En dolu yaklaşımın yönü: `main` / `side` |
| `max_approach_detector` | string | — | En dolu yaklaşımın dedektör ID'si |
| `level` | string | — | `low` / `medium` / `high` |
| `active_program` | string | — | Penceredeki son sinyal programı |
| `record_count` | int | — | Pencereye düşen raw kayıt sayısı |
| `expected_count` | int | — | Beklenen kayıt sayısı (dedektör sayısı × pencere süresi) — süreklilik için |
| `t0_max` | int | epoch ms | Penceredeki en geç raw kaydın `t0`'ı |
| `t1` | int | epoch ms | Spark'ın bu kaydı yazdığı an |

Örnek:
```json
{"run_id": "normal_s11_adaptive_20261209T1430", "junction_id": "J1", "window_start": 420.0, "window_end": 450.0, "avg_queue_veh": 6.3, "max_queue_veh": 11, "avg_wait_s": 17.2, "avg_accum_wait_s": 24.8, "avg_speed_mps": 2.4, "avg_occupancy_pct": 41.5, "main_occupancy_pct": 52.0, "side_occupancy_pct": 20.5, "max_approach_occupancy_pct": 61.0, "max_approach": "main", "max_approach_detector": "e2_J1_4", "level": "medium", "active_program": "fixed", "record_count": 120, "expected_count": 120, "t0_max": 1796500004010, "t1": 1796500006532}
```

---

## 9. `signal.commands` (karar servisi → sim runner)

Yalnızca `adaptive` koşular için yayınlanır (Bölüm 3). Karar servisi sürekli çalışan tek bir servis olduğundan
koşunun kontrol türünü `run_id`'deki `<kontrol>` kısmından okur (Bölüm 1); `fixed` koşulara komut üretmez.

**Karar kuralları** (`controller/logic.py`; değerler `config/thresholds.yaml` → `control`):

| Kural | Ayar | Değer |
|---|---|---|
| Kavşak sabit plandayken düzey N ardışık pencere `enter_level` ise → `enter_high` | `consecutive_high_windows`, `hysteresis.enter_level` | 3, `medium` |
| Kavşak yoğun plandayken düzey M ardışık pencere `exit_level` veya altındaysa → `exit_high` | `hysteresis.consecutive_exit_windows`, `hysteresis.exit_level` | 2, `low` |
| Aynı kavşakta iki plan değişikliği arası en az süre (sim s, pencere bitişine göre) | `min_control_interval_s` | 90 |
| Yön → plan eşlemesi | `direction_programs` | `main`: `main-long-green`, `side`: `side-priority` |

Hysteresis düzeyle uygulanır: giriş `medium` ve üstü (3 ardışık pencere), çıkış `low` (2 ardışık pencere); iki karar arasında en az
90 sn. Düzey `low` ile `medium` arasında tek tük gidip gelirse sayaçlar sıfırlandığı için plan değişmez (titreşim önlenir).
Doluluk eşiğiyle (ör. %60 / %45) uygulanmaz; koşularda doluluk ortalaması %20'yi geçmediği, `high` düzeyi çoğunlukla kuyruk
eşiğinden geldiği için tek gösterge yerine üç göstergeyi birleştiren `level` kullanılır.
Ardışıklık pencerelerin art arda gelmesiyle sayılır; araya eksik pencere girerse sayaçlar sıfırlanır.

**Kalibrasyon (12 Aralık, seed 11, adaptive, 2700 sn):** Giriş düzeyi `high` iken J3'te (main-surge) `high` ile `medium` art arda
geldiği için karar ancak 1740. sn'de çıktı; J1'de (side-inflow) `high` hep tek tük geldiği için hiç karar çıkmadı.
Giriş `medium` yapılınca:

| Senaryo | Kararlar (uygulama anı, sim sn) | Ort. bekleme* | Ort. zaman kaybı* |
|---|---|---|---|
| normal | yok (titreşim yok) | 33,6 sn | 57,8 sn |
| main-surge | J3 → main-long-green 1361, J1 → main-long-green 1648; J3 → fixed 2418, J1 → fixed 2598 | 134,2 sn (önce 164,2) | 178,1 sn (önce 212,1) |
| side-inflow | J1 → side-priority 1404, → fixed 1750, → side-priority 1934, → fixed 2280 | 36,2 sn (önce 59,7) | 58,9 sn (önce 87,3) |

\* SUMO özet istatistiği (koşu içinde yolculuğunu bitiren araçlar); "önce" = giriş `high` ile aynı koşu. Nihai sonuçlar tripinfo ile
3 seed üzerinden hesaplanır.

**Plan seçim kuralı:**

| Durum | Yeni program |
|---|---|
| `enter_high` ve `side_occupancy_pct > main_occupancy_pct` | `side-priority` |
| `enter_high` ve diğer tüm durumlar (J2 dahil, `side_occupancy_pct = null`) | `main-long-green` |
| `exit_high` (düzey M ardışık pencere `exit_level` veya altında) | `fixed` |

Seçilen plan kavşağın `network.yaml` → `alternatives` listesinde yoksa ana aks planı kullanılır.

**Sınırlılık (v1.0):** Kavşak yüksek durumdayken baskın yön değişirse (ör. `main-long-green` aktifken yan yol daha yoğun hale gelirse)
doğrudan diğer alternatife geçilmez; önce `exit_high` ile `fixed`'e dönülür. S2 (ana aks) ve S3 (yan yol) ayrı senaryolar olduğundan
bu durum pratikte nadirdir. Gerekirse yön değişimi için ayrı bir hysteresis payıyla `switch_direction` kuralı ileriki bir sürümde eklenebilir.

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `run_id` | string | — | |
| `command_id` | string | — | Komutun benzersiz kimliği (UUID) |
| `junction_id` | string | — | |
| `old_program_id` | string | — | Değişiklikten önceki program |
| `new_program_id` | string | — | Devreye alınacak program |
| `reason` | string | — | `enter_high` / `exit_high` |
| `trigger` | object | — | Kararı tetikleyen değerler: `level`, `avg_occupancy_pct`, `main_occupancy_pct`, `side_occupancy_pct`, `avg_queue_veh`, `consecutive_windows` |
| `window_end` | float | s (sim) | Kararı tetikleyen son pencerenin bitişi |
| `t0` | int | epoch ms | Tetikleyen metrik kaydının `t0_max`'ı |
| `t1` | int | epoch ms | Tetikleyen metrik kaydının `t1`'i |
| `t2` | int | epoch ms | Kararın verildiği an |

Örnek:
```json
{"run_id": "normal_s11_adaptive_20261209T1430", "command_id": "3f2a9c1e-7b4d-4e2a-9f10-2c6b8d1e5a77", "junction_id": "J1", "old_program_id": "fixed", "new_program_id": "main-long-green", "reason": "enter_high", "trigger": {"level": "high", "avg_occupancy_pct": 63.1, "main_occupancy_pct": 71.0, "side_occupancy_pct": 38.2, "avg_queue_veh": 12.4, "consecutive_windows": 3}, "window_end": 540.0, "t0": 1796500010010, "t1": 1796500012480, "t2": 1796500012610}
```

---

## 10. Komutun uygulanması (sim runner)

- Komut geldiği anda değil, **kavşağın mevcut döngüsü bittiğinde** (faz 0'a dönüşte) uygulanır.
  Böylece ışık sarı fazı atlamadan güvenli biçimde yeni programa geçer.
- Aynı kavşak için bekleyen bir komut varken yenisi gelirse, eskisi iptal edilir ve son gelen uygulanır
  (iptal edilen komut `applied=false`, `error="superseded"` ile raporlanır).
- Koşu, bekleyen komut uygulanamadan biterse komut `applied=false`, `error="run_ended"` ile raporlanır.
- Yalnızca kendi `run_id`'sine ait komutlar uygulanır; sim runner `signal.commands`'ı koşu başladığı andan itibaren okur.
- `setProgram()` sonrası yeni programın döngüsü faz 0'dan başlatılır.
- `t3`, `setProgram()` çağrısının **gerçekten yapıldığı** andır (komutun alındığı an değil).

---

## 11. `signal.applied` (sim runner → ClickHouse)

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `run_id` | string | — | |
| `command_id` | string | — | Uygulanan komutun kimliği |
| `junction_id` | string | — | |
| `old_program_id` | string | — | |
| `new_program_id` | string | — | |
| `applied` | bool | — | Komut başarıyla uygulandı mı |
| `error` | string \| null | — | Uygulanamadıysa nedeni: `superseded`, `run_ended` veya SUMO hata mesajı |
| `window_end` | float | s (sim) | Komuttan kopyalanır |
| `received_sim_time` | float | s (sim) | Komutun sim runner'a ulaştığı simülasyon anı |
| `sim_time_applied` | float | s (sim) | Komutun SUMO'da uygulandığı simülasyon anı (döngü sonu) |
| `t0`, `t1`, `t2` | int | epoch ms | Komuttan kopyalanır |
| `t3` | int | epoch ms | `setProgram()` çağrısının yapıldığı an |

Gecikme ölçüleri (ClickHouse'ta bu mesajdan hesaplanır):

| Ölçü | Hesap | Anlamı |
|---|---|---|
| Uçtan uca gecikme | `t3 − t0` | Proje dokümanı Bölüm 7'nin istediği ölçü |
| Spark aşaması | `t1 − t0` | Analiz katmanı |
| Karar aşaması | `t2 − t1` | Kontrol katmanı |
| Uygulama aşaması | `t3 − t2` | Kafka + döngü sonu beklemesi |
| Sistem kaynaklı sim. gecikmesi | `received_sim_time − window_end` | Veri hattının yarattığı gecikme |
| Döngü bekleme | `sim_time_applied − received_sim_time` | Güvenli geçiş için bilinçli bekleme |

---

## 12. ClickHouse'a yazım

ClickHouse, beş topic'i **Kafka Engine** tablolarıyla kendisi okur; servisler ClickHouse'a doğrudan yazmaz
(tek istisna: deney koşturucunun `runs` tablosu).

| Tablo | Kaynak |
|---|---|
| `raw_measurements` | `traffic.raw` |
| `metrics` | `traffic.metrics` |
| `decisions` | `signal.commands` |
| `applied` / `latency` | `signal.applied` |
| `spark_progress` | `spark.progress` |
| `raw_continuity` / `window_continuity` | `raw_measurements` / `metrics` üzerinde görünüm (süreklilik, Spark gecikmesi) |
| `runs` | Deney koşturucu (`experiments/`) koşu başında/sonunda doğrudan yazar: `run_id`, senaryo, tohum, kontrol türü, `SIM_SPEED`, başlangıç/bitiş zamanı |

Şema dosyaları: `clickhouse/` (init SQL).

### `spark.progress` (spark-streaming → ClickHouse)

Spark her mikro-batch için bir kayıt yazar (işlenen kayıt/saniye sistem metriği).

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `run_id` | string | — | Spark'ın çalıştığı koşu (`RUN_ID`, boşsa `dev-<zaman>`) |
| `batch_id` | int | — | Mikro-batch numarası |
| `ts` | int | epoch ms | Batch başlangıcı |
| `num_input_rows` | int | kayıt | Önceki batch'ten bu yana Kafka'dan okunan kayıt (ardışık bitiş offset'lerinin farkı) |
| `input_rows_per_s` | float \| null | kayıt/s | `num_input_rows` / önceki batch'ten bu yana geçen süre |
| `processed_rows_per_s` | float \| null | kayıt/s | `num_input_rows` / batch süresi — **işlenen kayıt/saniye** |
| `trigger_ms` | int \| null | ms | Batch'in toplam süresi |
| `watermark_sim_s` | float \| null | s (sim) | Batch'teki watermark (simülasyon saniyesi) |

Not: Kayıt sayısı Spark'ın `numInputRows` değerinden değil, Kafka offset'lerinden hesaplanır; `foreachBatch` ile
zincirli pencere birleşiminde Spark veri batch'i için `numInputRows = 0` raporlayabilmektedir (projede gözlendi).

---

## 13. Sistem ve trafik metriklerinin kaynağı

| Metrik (proje dokümanı Bölüm 8) | Kaynak |
|---|---|
| Uçtan uca gecikme | `signal.applied` (`t3 − t0`) |
| İşlenen kayıt/saniye | `spark_progress.processed_rows_per_s` (Spark mikro-batch ilerleme bilgisi + Kafka offset farkı) |
| Veri akışının sürekliliği | `raw_continuity` (kayıp/tekrar eden `seq`) + `window_continuity` (`record_count < expected_adj` olan pencereler; ilk pencere 29 sn) |
| Analiz katmanı gecikmesi | `window_continuity.spark_ms` (`t1 − t0_max`) |
| Bekleme süresi, seyahat süresi, duruş sayısı, ortalama hız, throughput | SUMO `tripinfo` / `summary` çıktıları (araç bazında, yolculuk sonunda) |
| Kuyruk uzunluğu | `metrics.avg_queue_veh` / `max_queue_veh` |

Not: Trafik metrikleri dedektörden değil, SUMO'nun yolculuk sonu çıktılarından hesaplanır.
Sim runner her koşuda SUMO'yu şu çıktılarla başlatır (`.sumocfg`'ye sabit ad yazılmaz; her koşu ayrı dosyaya yazılır):

| Dosya | İçerik |
|---|---|
| `sim/output/<run_id>_tripinfo.xml` | Araç başına: `duration` (seyahat), `waitingTime`, `waitingCount` (duruş), `timeLoss`, `departDelay`, `routeLength` |
| `sim/output/<run_id>_summary.xml` | Her saniye: yoldaki / tamamlanan araç sayısı (throughput), ortalama hız |

Koşu bitiminde yolda kalan araçlar da `tripinfo`'ya yazılır (`tripinfo-output.write-unfinished`);
böylece kuyrukta bekleyen araçlar sonuçlardan düşmez. Klasör `SIM_OUTPUT_DIR` ile değiştirilebilir; git'e eklenmez.

---

## 14. Bu sözleşmeden doğan işler

| İş | Sahibi | Hafta |
|---|---|---|
| `network.yaml`: dedektörlere `approach: main/side`, `alternatives` adları | A | 2 |
| `.env.example` + `kafka-init`: `TOPIC_APPLIED`, `CONTROL_MODE`, `SIM_SPEED` | B | 1–2 |
| ClickHouse şeması ve Kafka Engine tabloları (Bölüm 12) | B | 1–2 |
| `tlLogic` programları: `main-long-green`, `side-priority` | A | 2 |
| `tripinfo` / `summary` çıktıları (sim runner, koşu başına; v1.8) | A | 3 |
| Deney koşturucu: koşu izolasyonu ve `runs` tablosu (Bölüm 2, 12) | B | 3 |
| `spark.progress` topic'i ve `spark_progress` tablosu (v1.1) | B | 2 |
| Süreklilik görünümleri `raw_continuity`, `window_continuity` (v1.2) | B | 2 |
