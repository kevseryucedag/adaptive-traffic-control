# Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol ağında (OpenStreetMap → SUMO) trafik durumunu gerçek zamanlı veri akışıyla izleyen ve
yoğunluk eşikleri aşıldığında sinyal planını otomatik değiştiren, **eşik tabanlı** (ML/RL kullanmayan) bir prototip.

## Mimari

```
SUMO (sim/) ──TraCI──▶ Sim runner / producer (producer/) ──▶ Kafka: traffic.raw
Kafka: traffic.raw ──▶ Spark Structured Streaming (spark/) ──▶ Kafka: traffic.metrics
Kafka: traffic.metrics ──▶ Karar servisi (controller/) ──▶ Kafka: signal.commands
Kafka: signal.commands ──▶ Sim runner ── TraCI setProgram() ──▶ SUMO ──▶ Kafka: signal.applied
Kafka (4 topic) ──Kafka Engine──▶ ClickHouse (clickhouse/) ──▶ Grafana (grafana/)
```

Analiz (Spark) ve kontrol (karar servisi) katmanları ayrıdır; kontrol kararları Spark içinde uygulanmaz.
Servisler yalnızca Kafka'ya yazar; ClickHouse dört topic'i Kafka Engine ile kendisi okur.
Mesaj biçimleri ve kurallar: [`docs/contracts.md`](docs/contracts.md)

## Gereksinimler

- Docker Desktop (Windows'ta WSL 2 ile) veya Docker Engine + Docker Compose v2
- Git
- En az 8 GB RAM'in Docker'a ayrılabilmesi önerilir

## Kurulum ve çalıştırma

```bash
# Repoyu klonlayın (GitHub'daki "Code" butonundaki adres)
git clone <repo-adresi>
cd adaptive-traffic-control

# Ayar dosyasını oluştur (Windows PowerShell: Copy-Item .env.example .env)
cp .env.example .env

# Tüm servisleri başlat
docker compose up -d --build

# Durum kontrolü (tüm servisler "healthy" olmalı)
docker compose ps
```

Durdurmak için: `docker compose down` (veriler volume'larda korunur).
Verilerle birlikte tamamen silmek için: `docker compose down -v`

## Servisler ve portlar

| Servis | Açıklama | Bilgisayardan erişim |
|---|---|---|
| `kafka` | Mesaj aracısı (KRaft, tek düğüm) | `localhost:29092` |
| `kafka-init` | Topic'leri oluşturup kapanan tek seferlik servis | — |
| `clickhouse` | Analitik / zaman serisi veritabanı | HTTP `localhost:8123`, native `localhost:9000` |
| `clickhouse-init` | Tabloları ve Kafka Engine bağlantılarını kurup kapanan tek seferlik servis | — |
| `grafana` | Gerçek zamanlı dashboard | http://localhost:3000 |
| `spark-streaming` | Pencere tabanlı akış analizi | Spark UI http://localhost:4040 |
| `sumo-producer` | Headless SUMO + TraCI sim runner | — |
| `decision-service` | Eşik tabanlı karar servisi *(eklenecek)* | — |

Container'lar birbirine `traffic-net` ağı üzerinden servis adlarıyla bağlanır (ör. `kafka:9092`, `clickhouse:8123`).
Tüm port ve ayarlar `.env` dosyasından okunur.

## Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | Sim runner | Spark | Her dedektör için her simülasyon saniyesinde ham ölçüm |
| `traffic.metrics` | Spark | Karar servisi | Pencere bazlı kavşak göstergeleri ve yoğunluk düzeyi |
| `signal.commands` | Karar servisi | Sim runner | Sinyal planı değiştirme komutları |
| `signal.applied` | Sim runner | ClickHouse | SUMO'da uygulanan komutlar (uçtan uca gecikmenin bitişi) |
| `spark.progress` | Spark | ClickHouse | Mikro-batch ilerleme bilgisi (işlenen kayıt/saniye) |

Tüm topic'ler ClickHouse tarafından da okunur ve tablolara yazılır.
Mesaj şemaları: [`docs/contracts.md`](docs/contracts.md)

## Hızlı doğrulama

```bash
# Topic'ler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# ClickHouse tabloları (17 nesne: 6 tablo, 5 Kafka okuyucu, 5 materialized view, latency görünümü)
docker compose exec clickhouse clickhouse-client --user traffic --password traffic123 --database traffic --query "SHOW TABLES"

# Kafka'ya test mesajı gönderme (PowerShell; JSON tek tırnak içinde)
'{"run_id": "test_s0_fixed_x", ...}' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic traffic.raw
```

Grafana: http://localhost:3000 → Connections → Data sources → ClickHouse → **Test**

Dashboard: **Dashboards → Adaptif Trafik → Adaptif Trafik – Canlı İzleme**. Üstteki **Koşu** listesinden koşu seçilir (en yenisi varsayılan). Grafikler gerçek saate göre çizilir; eski bir koşu için zaman aralığını o koşunun saatine ayarlayın. Dashboard `grafana/make_dashboard.py` ile koddan üretilir; değişiklikten sonra `python grafana/make_dashboard.py` çalıştırın (Grafana 30 sn içinde yeniden yükler).

> Varsayılan kullanıcı adı/şifreler (`.env.example`) yalnızca yerel geliştirme içindir; gerçek bir ortamda `.env` içinde değiştirilmelidir.

## Klasör yapısı

```
sim/            OSM ağı, senaryolar, rota dosyaları, sinyal planları
producer/       TraCI → Kafka üretici (sim runner)
spark/          Spark Structured Streaming işi
controller/     Eşik tabanlı karar servisi
clickhouse/     Tablo şemaları ve Kafka Engine (sql/), kurulum betiği (init.sh)
grafana/        Datasource ve dashboard provisioning
config/         topics.yaml, thresholds.yaml, network.yaml
experiments/    Deney koşturucu ve sonuç analizi
docs/           Rapor, mimari çizimi, arayüz sözleşmesi
```

## Simülasyon (SUMO) ve senaryolar

**Çalışma alanı:** İnegöl (Bursa), Nuri Doğrul / Ankara Caddesi aksında ardışık 3 sinyalize kavşak (J1, J2, J3).
Ayrıntılar: [`docs/location.md`](docs/location.md) · Mimari: [`docs/architecture.png`](docs/architecture.png)

| Dosya | İçerik |
|---|---|
| `sim/network/inegol.net.xml` | OSM'den üretilen SUMO ağı |
| `sim/network/inegol.det.add.xml` | 11 adet E2 dedektörü (J1: 4, J2: 2, J3: 5) |
| `sim/network/inegol.tls.add.xml` | Sabit zamanlı baseline plan (`fixed`, Webster yöntemi) |
| `sim/scenarios/<senaryo>/<senaryo>_seed<N>.sumocfg` | Her senaryo ve tohum için çalıştırma dosyası |

**Senaryolar** (`config/scenarios.yaml`, tohumlar 11 / 22 / 33, süre 3600 sn):

| Senaryo | Açıklama |
|---|---|
| `normal` | Dengeli sentetik talep (~300 araç/saat) |
| *(Hafta 2)* | Ana aks ani talep artışı, yan yoldan yüksek katılım |

### Docker ile çalıştırma (SUMO kurulumu gerekmez)

```bash
docker compose up -d                              # Kafka, ClickHouse, Spark, Grafana
docker compose run --rm sumo-producer             # bir koşu: SUMO + producer → traffic.raw (SIM_SPEED hızında)
docker compose run --rm -e SIM_CONFIG=sim/scenarios/normal/normal_seed22.sumocfg sumo-producer
docker compose run --rm sumo-producer sumo -c sim/scenarios/normal/normal_seed11.sumocfg   # Kafka'sız, sadece SUMO
```

`sumo-producer`, `docker compose up` ile otomatik başlamaz: her çalıştırma bir deney koşusudur ve simülasyon bitince kapanır.
Kod değişince imajı yeniden derleyin: `docker compose build sumo-producer`

### Yerel çalıştırma (SUMO 1.28 kurulu ve `SUMO_HOME` tanımlıysa)

```bash
pip install pyyaml traci sumolib
sumo -c sim/scenarios/normal/normal_seed11.sumocfg        # ekransız
sumo-gui -c sim/scenarios/normal/normal_seed11.sumocfg    # görsel
```

### Dosyaları yeniden üretme

Ağ veya senaryo ayarı değişirse (`config/network.yaml`, `config/scenarios.yaml`), repo kökünden sırasıyla:

```bash
netconvert -c sim/network/inegol.netccfg          # ağ
python sim/network/make_detectors.py              # dedektörler
python sim/scenarios/generate_routes.py           # rotalar ve .sumocfg
python sim/network/make_fixed_plan.py             # sabit zamanlı plan
```

Aynı girdilerle her bilgisayarda birebir aynı dosyalar üretilir. Ayrıntılar: [`docs/contributing.md`](docs/contributing.md)

## Deneylerin çalıştırılması

Kontrol türü ve simülasyon hızı `.env` dosyasından seçilir:

| Ayar | Değerler |
|---|---|
| `CONTROL_MODE` | `fixed` (sabit zamanlı) / `adaptive` (eşik tabanlı) |
| `SIM_SPEED` | Simülasyonun gerçek zamanın kaç katı hızda koşacağı (varsayılan 5) |

Tüm deney matrisi (senaryo × kontrol türü × seed) tek komutla çalışır; her koşuda Spark koşuya özel `RUN_ID` ile yeniden başlatılır (koşu izolasyonu), `runs` tablosu güncellenir ve süreklilik özeti `experiments/results/runs.csv` dosyasına yazılır:

```bash
python experiments/run_matrix.py --dry-run                    # planı göster
python experiments/run_matrix.py --modes fixed                # 3 senaryo × 3 seed, sabit zamanlı
python experiments/run_matrix.py                              # tam matris (adaptive için karar servisi gerekir)
python experiments/run_matrix.py --scenarios normal --seeds 11 --modes fixed --end 900   # kısa deneme
```

## Sorun giderme

- **`failed to connect to the docker API`** → Docker Desktop çalışmıyor; açıp "Engine running" olmasını bekleyin.
- **Servis `.env` değişkeni bulamıyor** → `.env.example`'daki yeni satırları kendi `.env` dosyanıza ekleyin.
- **Ağ hatası (`network ... not found`)** → `docker compose down` ardından `docker compose up -d`.
- **Spark test verisini ikinci kez işlemiyor** → Her koşuda `sim_time` 0'dan başladığı için aynı Spark çalışması ikinci gönderimi watermark nedeniyle "geç gelmiş" sayar. Tekrar göndermeden önce `docker compose restart spark-streaming` çalıştırın ve loglarda yeni `run_id` görünene kadar bekleyin (docs/contracts.md Bölüm 2, koşu izolasyonu).
- **ClickHouse şeması değişti ama tablolar eski** → Şema `IF NOT EXISTS` ile kurulur, var olan tabloyu güncellemez. Değişen tablo/görünümü `DROP` edip `docker compose up clickhouse-init` çalıştırın (geliştirme ortamında `docker compose down -v` tüm verileri silerek sıfırdan kurar).
- **Windows'ta betikler satır sonu hatası veriyor** → Repo `.gitattributes` ile LF kullanır; `git config --global core.autocrlf input` önerilir.

## Kullanılan teknolojiler

SUMO, OpenStreetMap, Python + TraCI, Apache Kafka, Apache Spark Structured Streaming, ClickHouse, Grafana, Docker Compose, Git
