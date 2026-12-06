# SUMO simülasyon servisi (sim runner / producer)
# SUMO'yu ekransız (headless) çalıştırır; producer/sim_runner.py ölçümleri Kafka'ya (traffic.raw) gönderir.
#
# Compose ile (önerilen):  docker compose run --rm sumo-producer
# Başka senaryo/seed:      docker compose run --rm -e SIM_CONFIG=sim/scenarios/normal/normal_seed22.sumocfg sumo-producer
# Kafka'sız, sadece SUMO:  docker compose run --rm sumo-producer sumo -c sim/scenarios/normal/normal_seed11.sumocfg

ARG PYTHON_VERSION=3.11
FROM python:${PYTHON_VERSION}-slim

# FROM'dan sonra ARG'lar yeniden tanımlanmalı
ARG PYTHON_VERSION=3.11
ARG SUMO_VERSION=1.28.0

# SUMO, Windows'taki kurulumla aynı sürüm (1.28.0) olsun diye pip paketinden kurulur.
# eclipse-sumo paketi SUMO'yu site-packages/sumo altına kurar; SUMO_HOME orayı gösterir.
ENV SUMO_HOME=/usr/local/lib/python${PYTHON_VERSION}/site-packages/sumo \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir --default-timeout=300 --retries 10 \
        eclipse-sumo==${SUMO_VERSION} \
        traci==${SUMO_VERSION} \
        sumolib==${SUMO_VERSION} \
        pyyaml \
 && sumo --version | head -n 1 \
 && test -f "$SUMO_HOME/tools/randomTrips.py"

# SUMO'nun Linux ikili dosyaları, ekransız (headless) çalışırken bile X11/OpenGL kütüphanelerine bağlı.
# python:slim imajında olmadıkları için kurulur. Bu katman pip katmanından SONRA durur ki
# 150 MB'lık SUMO indirmesi Docker önbelleğinden gelsin, tekrar inmesin.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        libx11-6 libxext6 libxrender1 libxft2 libxcursor1 libxi6 libxrandr2 libxfixes3 \
        libgl1 libglu1-mesa libfontconfig1 libfreetype6 libgomp1 \        
        libgl1 libglu1-mesa libfontconfig1 libfreetype6 libgomp1 libatomic1 \
 && rm -rf /var/lib/apt/lists/*

# Eksik paylaşımlı kütüphane kalmışsa build burada, hepsini listeleyerek dursun
RUN for b in sumo duarouter; do \
        missing=$(ldd "$SUMO_HOME/bin/$b" | grep "not found" || true); \
        if [ -n "$missing" ]; then echo "$b icin eksik kutuphaneler:"; echo "$missing"; exit 1; fi; \
    done \
 && sumo --version > /tmp/sumo_version.txt \
 && head -n 1 /tmp/sumo_version.txt

WORKDIR /app

# Producer bağımlılıkları: traci/sumolib aynı sürümle zaten kurulu, burada confluent-kafka eklenir.
# requirements.txt ayrı kopyalanır ki kod değişince bu katman önbellekten gelsin.
COPY producer/requirements.txt producer/requirements.txt
RUN pip install --no-cache-dir --default-timeout=300 --retries 10 -r producer/requirements.txt

# Ağ, dedektörler, sinyal planları, senaryolar ve producer kodu
COPY config/ config/
COPY sim/ sim/
COPY producer/ producer/

# Hangi senaryonun çalışacağı dışarıdan verilir (kod içine gömülü değil)
ENV SIM_CONFIG=sim/scenarios/normal/normal_seed11.sumocfg

CMD ["python", "producer/sim_runner.py"]