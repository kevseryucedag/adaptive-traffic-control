# Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol ağında (OpenStreetMap → SUMO) trafik durumunu gerçek zamanlı veri akışıyla izleyen ve
yoğunluk eşikleri aşıldığında sinyal planını otomatik değiştiren, **eşik tabanlı** (ML/RL kullanmayan) bir prototip.
Sabit zamanlı kontrol ile eşik tabanlı adaptif kontrol aynı ağ, rota dosyaları ve süreyle karşılaştırılır.

## Mimari

```
SUMO (sim/) ──TraCI──▶ Sim runner / producer (producer/) ──▶ Kafka: traffic.raw
Kafka: traffic.raw ──▶ Spark Structured Streaming (spark/) ──▶ Kafka: traffic.metrics
Kafka: traffic.metrics ──▶ Karar servisi (controller/) ──▶ Kafka: signal.commands
Kafka: signal.commands ──▶ Sim runner ── TraCI setProgram() ──▶ SUMO ──▶ Kafka: signal.applied
Kafka (5 topic) ──Kafka Engine──▶ ClickHouse (clickhouse/) ──▶ Grafana (grafana/)
```

- Analiz (Spark) ve kontrol (karar servisi) katmanları ayrıdır; kontrol kararları Spark içinde uygulanmaz.
- Servisler yalnızca Kafka'ya yazar; ClickHouse topic'leri Kafka Engine ile kendisi okur.
- Her mesaj zaman damgası taşır: t0 üretim, t1 Spark penceresi, t2 karar, t3 SUMO'da uygulama → uçtan uca gecikme = t3 − t0.
- Mesaj biçimleri, kurallar ve ölçümler: [`docs/contracts.md`](docs/contracts.md) · Çizim: [`docs/architecture.png`](docs/architecture.png)

## Gereksinimler

- Docker Desktop (Windows'ta WSL 2 ile) veya Docker Engine + Docker Compose v2
- Git
- Python 3.10+ (deney koşturucu ve analiz için; analizde `matplotlib`: `python -m pip install matplotlib`)
- En az 8 GB RAM'in Docker'a ayrılabilmesi önerilir

SUMO'yu bilgisayara kurmak gerekmez; simülasyon `sumo-producer` container'ında çalışır.

## Kurulum ve çalıştırma

```bash
# Repoyu klonlayın (GitHub'daki "Code" butonundaki adres)
git clone <repo-adresi>
cd adaptive-traffic-control

# Ayar dosyasını oluşturun (Windows PowerShell: Copy-Item .env.example .env)
cp .env.example .env

# Tüm servisleri başlatın (Kafka, ClickHouse, Spark, karar servisi, Grafana)
docker compose up -d --build

# Simülasyon imajını derleyin (bir kez; kod değişince tekrar)
docker compose build sumo-producer

# Durum kontrolü (servisler "healthy" / "running" olmalı)
docker compose ps
```

Bir koşu başlatmak (normal senaryo, seed 11, `.env`'deki kontrol türü ve hızla):

```bash
docker compose run --rm sumo-producer
```

Durdurmak için: `docker compose down` (veriler volume'larda korunur). Verilerle birlikte silmek için: `docker compose down -v`

## Servisler ve portlar

| Servis | Açıklama | Bilgisayardan erişim |
|---|---|---|
| `kafka` | Mesaj aracısı (KRaft, tek düğüm) | `localhost:29092` |
| `kafka-init` | Topic'leri oluşturup kapanan tek seferlik servis | — |
| `clickhouse` | Analitik / zaman serisi veritabanı | HTTP `localhost:8123`, native `localhost:9000` |
| `clickhouse-init` | Tabloları, Kafka Engine bağlantılarını ve görünümleri kurup kapanan tek seferlik servis | — |
| `spark-streaming` | Pencere tabanlı akış analizi (30 sn tumbling, watermark 2 sn) | Spark UI http://localhost:4040 |
| `controller` | Eşik tabanlı karar servisi | — |
| `grafana` | Gerçek zamanlı dashboard | http://localhost:3000 |
| `sumo-producer` | Headless SUMO + TraCI sim runner (her çalıştırma bir koşu) | — |

Container'lar birbirine `traffic-net` ağı üzerinden servis adlarıyla bağlanır (ör. `kafka:9092`, `clickhouse:8123`).
Tüm port ve ayarlar `.env` dosyasından okunur; kodda sabit değer yoktur.

## Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | Sim runner | Spark | Her dedektör için her simülasyon saniyesinde ham ölçüm (t0, `seq`) |
| `traffic.metrics` | Spark | Karar servisi | Pencere bazlı kavşak göstergeleri ve yoğunluk düzeyi (t1) |
| `signal.commands` | Karar servisi | Sim runner | Sinyal planı değiştirme komutları (t2) |
| `signal.applied` | Sim runner | ClickHouse | SUMO'da uygulanan komutlar (t3) |
| `spark.progress` | Spark | ClickHouse | Mikro-batch ilerleme bilgisi (işlenen kayıt/saniye) |

## Ayarlar

| Dosya | İçerik |
|---|---|
| `.env` | Host/port, imaj sürümleri, `CONTROL_MODE` (`fixed` / `adaptive`), `SIM_SPEED` (varsayılan 5) |
| `config/topics.yaml` | Topic adları |
| `config/network.yaml` | Ağ dosyaları, kavşak (TLS) kimlikleri, dedektörler ve yönleri, alternatif planlar |
| `config/scenarios.yaml` | Senaryolar, seed'ler (11 / 22 / 33), süre (3600 sn) |
| `config/thresholds.yaml` | Pencere ve watermark; düşük / orta / yüksek eşikleri; karar kuralları |

**Karar kuralları** (`thresholds.yaml` → `control`; docs/contracts.md Bölüm 9):
düzey 3 ardışık pencere `medium` ve üstü → yoğun yönün planı (`main-long-green` / `side-priority`);
2 ardışık pencere `low` → sabit plan; iki karar arasında en az 90 sn. Komutlar sinyal döngüsü sonunda uygulanır.

## Simülasyon ve senaryolar

**Çalışma alanı:** İnegöl (Bursa), Nuri Doğrul / Ankara Caddesi aksında ardışık 3 sinyalize kavşak (J1, J2, J3).
Ayrıntılar: [`docs/location.md`](docs/location.md)

| Dosya | İçerik |
|---|---|
| `sim/network/inegol.net.xml` | OSM'den üretilen SUMO ağı |
| `sim/network/inegol.det.add.xml` | 11 adet E2 dedektörü (J1: 4, J2: 2, J3: 5) |
| `sim/network/inegol.tls.add.xml` | Sabit zamanlı baseline plan (`fixed`, Webster yöntemi) |
| `sim/network/inegol.alt.add.xml` | Alternatif planlar (`main-long-green`, `side-priority`) |
| `sim/scenarios/<senaryo>/<senaryo>_seed<N>.sumocfg` | Her senaryo ve seed için çalıştırma dosyası |

| Senaryo | Açıklama |
|---|---|
| `normal` | Dengeli sentetik talep (~300 araç/saat) |
| `main-surge` | Ana aks ani talep artışı: Ankara Cd.'den batıya, 1200–2100. sn arası +600 araç/saat |
| `side-inflow` | Yan yoldan yüksek katılım: İstiklal Cd.'den J1'e, 1200–2100. sn arası +450 araç/saat |

Yoğun senaryoların temel trafiği normal senaryoyla aynıdır; aynı seed her iki kontrol türünde birebir aynı talebi üretir.

### Dosyaları yeniden üretme

Ağ veya senaryo ayarı değişirse (`config/network.yaml`, `config/scenarios.yaml`), SUMO kurulu bir ortamda repo kökünden:

```bash
netconvert -c sim/network/inegol.netccfg          # ağ
python sim/network/make_detectors.py              # dedektörler
python sim/scenarios/generate_routes.py           # rotalar ve .sumocfg
python sim/network/make_fixed_plan.py             # sabit zamanlı plan
python sim/network/make_alt_plans.py              # alternatif planlar (--check ile sağlama testi)
```

Aynı girdilerle her bilgisayarda birebir aynı dosyalar üretilir. Ayrıntılar: [`docs/contributing.md`](docs/contributing.md)

### İkinci ağla çalıştırma (modülerlik)

Sistem kod değişmeden başka bir ağda çalışır; ağ yalnızca `.env`'deki üç satırla seçilir. Örnek olarak
`netgenerate` ile üretilmiş 3 kavşaklı bir ızgara ağı (3×1, `sim/grid/`, `config/grid/`) repoda hazırdır.
Batı–doğu aks ana aks, kuzey–güney kollar yan yoldur; kavşak adları yine J1–J3 olduğu için Grafana paneli aynen çalışır.

1. `.env`'ye ekleyin:
   ```
   NETWORK_CONFIG=./config/grid/network.yaml
   SCENARIOS_CONFIG=./config/grid/scenarios.yaml
   SIM_CONFIG=sim/grid/scenarios/main-surge/main-surge_seed11.sumocfg
   ```
2. Servisleri yeni ayarlarla başlatın ve bir koşu çalıştırın:
   ```bash
   docker compose --profile sim build sumo-producer
   docker compose up -d
   docker compose restart spark-streaming controller      # 60 sn bekleyin
   docker compose run --rm -e CONTROL_MODE=adaptive sumo-producer python producer/sim_runner.py --end 2400
   ```
   Beklenen: J1'de yoğunlukta `fixed -> main-long-green`, yoğunluk bitince `main-long-green -> fixed`.
3. İnegöl ağına dönmek için üç satırı silin (ya da varsayılan değerlere çevirin) ve 2. adımdaki `up` ve `restart` komutlarını tekrarlayın.

Izgara dosyalarını yeniden üretmek için (`sim/grid/grid.netgcfg` ağın tarifidir):

```bash
G="--network-yaml config/grid/network.yaml"
netgenerate -c sim/grid/grid.netgcfg
python sim/network/make_detectors.py $G
python sim/scenarios/generate_routes.py $G --scenarios-yaml config/grid/scenarios.yaml
python sim/network/make_fixed_plan.py $G
python sim/network/make_alt_plans.py $G
python sim/scenarios/generate_routes.py $G --scenarios-yaml config/grid/scenarios.yaml   # planlar .sumocfg'ye girsin
```

`experiments/run_matrix.py` yalnızca `sim/scenarios/` altındaki (İnegöl) senaryoları koşturur; ikinci ağ tek koşularla denenir.

## Deneylerin çalıştırılması

**1. Deney matrisi** (senaryo × kontrol türü × seed = 3 × 2 × 3 = 18 koşu, her biri ~12 dk). Her koşuda Spark
koşuya özel `RUN_ID` ile yeniden başlatılır (koşu izolasyonu), `runs` tablosu güncellenir ve SUMO tripinfo/summary
çıktıları `sim/output/<run_id>_*.xml` dosyalarına yazılır:

```bash
python experiments/run_matrix.py --dry-run                    # planı göster
python experiments/run_matrix.py                              # tam matris
python experiments/run_matrix.py --modes fixed                # yalnızca sabit zamanlı
python experiments/run_matrix.py --scenarios side-inflow --seeds 11 --modes adaptive --end 900   # kısa deneme
```

**2. Analiz** (trafik ve sistem metrikleri, seed ortalaması ± std, sabit / adaptif % iyileşme, grafikler):

```bash
python experiments/analyze.py                 # 3600 sn'lik koşular
```

Çıktılar `experiments/results/` altındadır: `summary.md` (senaryo bazında tablolar), `system.md` (gecikme, kayıt/sn,
süreklilik), `run_metrics.csv` (koşu başına) ve `figures/` (çubuk grafikler, plan değişimleri işaretli kuyruk – zaman,
gecikme dağılımı). Raporda kullanılan nihai sonuçlar (18 koşu) `experiments/final_results/` altındadır.
Tek bir tripinfo dosyası için: `python experiments/tripinfo.py sim/output/<run_id>_tripinfo.xml --end 3600`

**3. Canlı izleme:** Grafana http://localhost:3000 (kullanıcı/şifre `.env`) → **Dashboards → Adaptif Trafik →
Adaptif Trafik – Canlı İzleme**. Üstteki **Koşu** listesinden koşu seçilir (en yenisi varsayılan). Grafikler gerçek
saate göre çizilir; eski bir koşu için zaman aralığını o koşunun saatine ayarlayın. Dashboard koddan üretilir
(`grafana/make_dashboard.py`); değişiklikten sonra `python grafana/make_dashboard.py` çalıştırın.

**4. Birim testleri** (karar servisi kuralları; Docker gerekmez):

```bash
python -m unittest discover -s controller/tests -v
```

> **Deney ortamı:** Koşuları dizüstü bilgisayar prizdeyken ve en yüksek güç modunda çalıştırın. Pille çalışırken
> Spark batch süresi yaklaşık iki katına çıkar ve gecikme ölçümleri bozulur.

## Ek: MARL karşılaştırması (ek puan)

Eşik tabanlı kontrol, çok ajanlı pekiştirmeli öğrenme yöntemleri (MAPPO, QMIX, MADDPG) ile de karşılaştırılmıştır.
Bu deney ana sistemden bağımsızdır (`experiments/marl/`): Kafka, Spark ve karar servisi kullanılmaz; SUMO doğrudan
sumo-rl ile çalıştırılır ve algoritmalar EPyMARL ile eğitilir. Projenin kontrol yöntemi eşik tabanlı sistemdir; MARL
yalnızca ek bir karşılaştırma koludur.

- Kurulum (WSL Ubuntu, Python 3.11), eğitim ve değerlendirme: [`experiments/marl/README.md`](experiments/marl/README.md)
- Sonuç tablosu: [`experiments/marl/results.md`](experiments/marl/results.md); rapor Ek A ve Şekil A.1
  (`docs/figures/marl_comparison.png`)

## Hızlı doğrulama

```bash
# Topic'ler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# ClickHouse nesneleri (6 tablo, 5 Kafka okuyucu, 5 materialized view, 3 görünüm)
docker compose exec clickhouse clickhouse-client --user traffic --password traffic123 --database traffic --query "SHOW TABLES"

# Son koşunun sürekliliği (kayıp ve tekrar eden mesaj)
docker compose exec clickhouse clickhouse-client --user traffic --password traffic123 --database traffic --query "SELECT * FROM raw_continuity ORDER BY run_id DESC LIMIT 5"
```

> Varsayılan kullanıcı adı/şifreler (`.env.example`) yalnızca yerel geliştirme içindir.

## Klasör yapısı

```
sim/            OSM ağı, senaryolar, rota dosyaları, sinyal planları (grid/: ikinci ağ; output/: koşu çıktıları, git'e girmez)
producer/       TraCI → Kafka sim runner (komut uygulama dahil)
spark/          Spark Structured Streaming işi
controller/     Eşik tabanlı karar servisi ve birim testleri
clickhouse/     Tablo şemaları, Kafka Engine ve görünümler (sql/), kurulum betiği (init.sh)
grafana/        Datasource ve dashboard provisioning (make_dashboard.py)
config/         topics.yaml, network.yaml, scenarios.yaml, thresholds.yaml (grid/: ikinci ağın ayarları)
experiments/    Deney koşturucu, tripinfo ayrıştırıcı, analiz (results/: yerel çıktılar, git'e girmez;
                final_results/: raporun nihai sonuçları; marl/: ek puan MARL karşılaştırması)
docs/           Rapor, mimari çizimi, arayüz sözleşmesi, konum
```

## Sorun giderme

- **`failed to connect to the docker API`** → Docker Desktop çalışmıyor; açıp "Engine running" olmasını bekleyin.
- **`run_matrix.py` / `analyze.py` bağlantı hatası (`ConnectionRefused`)** → Servisler kapalı; önce `docker compose up -d`.
- **Elle koşu başlatınca pencereler gelmiyor** → Önceki koşunun watermark'ı Spark'ta kalır (koşu sonu işareti watermark'ı ileri taşır). Her elle koşudan önce `docker compose restart spark-streaming` çalıştırın; `run_matrix.py` bunu kendisi yapar.
- **Gecikme beklenenden yüksek** → Bilgisayar pilde veya güç tasarrufunda olabilir (bkz. Deney ortamı).
- **`thresholds.yaml` değişti ama karar servisi eski kuralla çalışıyor** → Ayarlar açılışta okunur: `docker compose restart controller` (logda `giriş=...` satırını kontrol edin).
- **Grafana'da eski koşu görünmüyor** → Zaman aralığını koşunun saatine ayarlayın; adres çubuğundaki `var-run_id` koşuyu sabitler, listeden yeni koşuyu seçin.
- **Servis `.env` değişkeni bulamıyor** → `.env.example`'daki yeni satırları kendi `.env` dosyanıza ekleyin.
- **ClickHouse şeması değişti ama tablolar eski** → Şema `IF NOT EXISTS` ile kurulur. Değişen tabloyu `DROP` edip `docker compose up clickhouse-init` çalıştırın (ya da `docker compose down -v` ile sıfırdan kurun).
- **Ağ hatası (`network ... not found`)** → `docker compose down` ardından `docker compose up -d`.
- **Windows'ta SUMO açılmıyor** → Akıllı Uygulama Denetimi imzasız programları engelleyebilir; SUMO'yu Docker (`sumo-producer`) ya da WSL Ubuntu içinde çalıştırın.
- **Windows'ta betikler satır sonu hatası veriyor** → Repo `.gitattributes` ile LF kullanır; `git config --global core.autocrlf input` önerilir.

## Kullanılan teknolojiler

| Bileşen | Sürüm |
|---|---|
| SUMO / TraCI | 1.28.0 |
| OpenStreetMap | yol geometrisi (docs/location.md) |
| Apache Kafka (KRaft) | 3.9.1 |
| Apache Spark Structured Streaming | 3.5.5 |
| ClickHouse | 25.8 |
| Grafana (+ ClickHouse datasource) | 12.2.0 |
| Python | confluent-kafka, kafka-python, PyYAML, matplotlib |
| Docker Compose, Git | — |
