#!/usr/bin/env bash
# QMIX / MADDPG eğitimi (İnegöl ağı): her senaryo için ayrı eğitim, eğitim rotaları seed 11.
# Tüm koşular (algoritma × senaryo) aynı anda arka planda çalışır.
#
# Kullanım (WSL, ~/marl kurulu; README.md):
#   bash train.sh                    # qmix + maddpg, 3 senaryo = 6 koşu
#   bash train.sh maddpg             # yalnızca maddpg
#   DRY=1 bash train.sh              # komutları yalnızca yazdır
#   T_MAX=2000 bash train.sh qmix    # kısa deneme
# Kayıtlar: ~/marl/logs/<alg>_<senaryo>.log  ·  Modeller: ~/marl/epymarl/results/models/
set -u

ALGS=${*:-"qmix maddpg"}
SCENARIOS=${SCENARIOS:-"normal main-surge side-inflow"}
SEED=${TRAIN_SEED:-11}
T_MAX=${T_MAX:-150000}
DATA=${DATA:-$HOME/marl/inegol}          # inegol.net.xml + <senaryo>/<senaryo>_seed<N>.rou.xml (+ .flows.xml)
LOGS=${LOGS:-$HOME/marl/logs}
EPYMARL=${EPYMARL:-$HOME/marl/epymarl}

# Hiperparametreler (EPyMARL varsayılanlarından farklı olanlar):
#   t_max 150000      : 3600 sn'lik bölüm = 720 adım → ~210 bölüm
#   train_iters 5     : bölüm başına 5 öğrenme adımı (EPyMARL'da 1; README'deki run.py düzeltmesi gerekir)
#   batch_size 16     : öğrenme adımı başına 16 bölüm (varsayılan 32); 5 × 16 ile bölüm süresi ~25 → ~45 sn
#                       → ~1050 öğrenme adımı (varsayılan ayarlarla ~210 olurdu)
#   buffer_size 250   : varsayılan QMIX 5000 / MADDPG 50000 bölüm; tüm eğitim (~210 bölüm) sığar, bellek ~1 GB/koşu
#   save_model        : değerlendirme için her 50k adımda model kaydı
#   test_nepisode 1   : ortam belirlenimci (aynı rota, aynı SUMO seed'i); test bölümü tek koşu
#   OMP_NUM_THREADS 1 : 6 koşu aynı anda çalışırken işlemciyi paylaşmak için
HP="t_max=$T_MAX train_iters=5 batch_size=16 buffer_size=250 save_model=True save_model_interval=50000 \
test_interval=20000 test_nepisode=1 log_interval=10000 runner_log_interval=10000 learner_log_interval=10000"

mkdir -p "$LOGS"
[ -z "${DRY:-}" ] && source "$HOME/marl/.venv/bin/activate"
cd "$EPYMARL" || exit 1

for alg in $ALGS; do
  for sc in $SCENARIOS; do
    rou="$DATA/$sc/${sc}_seed${SEED}.rou.xml"
    flows="$DATA/$sc/${sc}_seed${SEED}.flows.xml"
    routes="$rou"; [ -f "$flows" ] && routes="$rou,$flows"
    log="$LOGS/${alg}_${sc}.log"
    cmd="python src/main.py --config=$alg --env-config=sumo with env_args.net_file=$DATA/inegol.net.xml \
env_args.route_file=$routes label=${alg}_${sc} $HP"
    if [ -n "${DRY:-}" ]; then
      echo "$cmd"; echo
      continue
    fi
    [ -f "$rou" ] || { echo "rota dosyası yok: $rou"; exit 1; }
    echo "$(date +%H:%M) başladı: $alg $sc  → $log"
    OMP_NUM_THREADS=1 PYTHONPATH="$HOME/marl" $cmd > "$log" 2>&1 &
    sleep 15   # SUMO portlarının ve sonuç klasörlerinin çakışmaması için koşuları aralıklı başlat
  done
done
wait
[ -z "${DRY:-}" ] && echo "$(date +%H:%M) bitti: $ALGS"
