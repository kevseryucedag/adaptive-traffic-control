# Adaptif Trafik Sinyal Kontrol Sistemi

Gerçek bir kentsel yol ağında (OpenStreetMap → SUMO) trafik durumunu gerçek zamanlı veri akışıyla izleyen ve
yoğunluk eşikleri aşıldığında sinyal planını otomatik değiştiren, **eşik tabanlı** (ML/RL kullanmayan) bir prototip.

## Mimari

```
SUMO (sim/) ──TraCI──▶ Producer (producer/) ──▶ Kafka: traffic.raw
Kafka: traffic.raw ──▶ Spark Structured Streaming (spark/) ──▶ Kafka: traffic.metrics + ClickHouse
Kafka: traffic.metrics ──▶ Karar servisi (controller/) ──▶ Kafka: signal.commands
Kafka: signal.commands ──▶ Sim runner ── TraCI setProgram() ──▶ SUMO
ClickHouse (clickhouse/) ──▶ Grafana (grafana/)
```

Analiz (Spark) ve kontrol (karar servisi) katmanları ayrıdır; kontrol kararları Spark içinde uygulanmaz.

## Gereksinimler

- Docker Desktop (Windows'ta WSL 2 ile) veya Docker Engine + Docker Compose v2
- Git
- En az 8 GB RAM'in Docker'a ayrılabilmesi önerilir

## Kurulum ve çalıştırma

````bash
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
| `grafana` | Gerçek zamanlı dashboard | http://localhost:3000 |
| `spark-streaming` | Pencere tabanlı akış analizi | Spark UI http://localhost:4040 |
| `sumo-producer` | SUMO + TraCI üretici *(eklenecek)* | — |
| `decision-service` | Eşik tabanlı karar servisi *(eklenecek)* | — |

Container'lar birbirine `traffic-net` ağı üzerinden servis adlarıyla bağlanır (ör. `kafka:9092`, `clickhouse:8123`).
Tüm port ve ayarlar `.env` dosyasından okunur.

## Kafka topic'leri

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | Producer | Spark | SUMO'dan ham kavşak/şerit kayıtları |
| `traffic.metrics` | Spark | Karar servisi | Pencere bazlı kavşak göstergeleri ve yoğunluk düzeyi |
| `signal.commands` | Karar servisi | Sim runner | Sinyal planı değiştirme komutları |

Mesaj şemaları: `docs/contracts.md` *(hazırlanıyor)*

## Hızlı doğrulama

```bash
# Topic'ler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# ClickHouse
docker compose exec clickhouse clickhouse-client --user traffic --password traffic123 --query "SHOW DATABASES"
```

Grafana: http://localhost:3000 → Connections → Data sources → ClickHouse → **Test**

> Varsayılan kullanıcı adı/şifreler (`.env.example`) yalnızca yerel geliştirme içindir; gerçek bir ortamda `.env` içinde değiştirilmelidir.

## Klasör yapısı

```
sim/            OSM ağı, senaryolar, rota dosyaları, sinyal planları
producer/       TraCI → Kafka üretici (sim runner)
spark/          Spark Structured Streaming işi
controller/     Eşik tabanlı karar servisi
clickhouse/     Tablo şemaları (init SQL)
grafana/        Datasource ve dashboard provisioning
config/         topics.yaml, thresholds.yaml, network.yaml
experiments/    Deney koşturucu ve sonuç analizi
docs/           Rapor, mimari çizimi, arayüz sözleşmesi
```

## Deneylerin çalıştırılması

*(Hafta 3–4'te eklenecek: 3 senaryo × 2 kontrol türü × 3 tohum)*

## Sorun giderme

- **`failed to connect to the docker API`** → Docker Desktop çalışmıyor; açıp "Engine running" olmasını bekleyin.
- **Servis `.env` değişkeni bulamıyor** → `.env.example`'daki yeni satırları kendi `.env` dosyanıza ekleyin.
- **Ağ hatası (`network ... not found`)** → `docker compose down` ardından `docker compose up -d`.
- **Windows'ta betikler satır sonu hatası veriyor** → Repo `.gitattributes` ile LF kullanır; `git config --global core.autocrlf input` önerilir.

## Kullanılan teknolojiler

SUMO, OpenStreetMap, Python + TraCI, Apache Kafka, Apache Spark Structured Streaming, ClickHouse, Grafana, Docker Compose, Git