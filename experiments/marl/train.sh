#!/usr/bin/env bash
# QMIX / MADDPG eğitimi (İnegöl ağı): her senaryo için ayrı eğitim, eğitim rotaları seed 11.
# Bir algoritmanın 3 senaryosu aynı anda arka planda çalışır; bitince sıradaki algoritmaya geçilir.
#
# Kullanım (WSL, ~/marl kurulu; README.md):
#   bash train.sh                    # qmix, sonra maddpg
#   bash train.sh maddpg             # yalnızca maddpg
#   DRY=1 bash train.sh              # komutları yalnızca yazdır
#   T_MAX=2000 bash train.sh qmix    # kısa deneme
# Kayıtlar: ~/marl/logs/<alg>_<senaryo>.log  ·  Modeller: ~/marl/epymarl/results/models/
set -u

ALGS=${*:-"qmix maddpg"}
SCENARIOS=${SCENARIOS:-"normal main-surge side-inflow"}
SEED=${TRAIN_SEED:-11}
T_MAX=${T_MAX:-200000}
DATA=${DATA:-$HOME/marl/inegol}          # inegol.net.xml + <senaryo>/<senaryo>_seed<N>.rou.xml (+ .flows.xml)
LOGS=${LOGS:-$HOME/marl/logs}
EPYMARL=${EPYMARL:-$HOME/marl/epymarl}

# Hiperparametreler (EPyMARL varsayılanlarından farklı olanlar):
#   buffer_size 500   : varsayılan QMIX 5000 / MADDPG 50000 bölüm; 720 adımlık bölümlerde bellek için küçültüldü
#                       (200k adım ≈ 280 bölüm, 500 yeterli)
#   save_model        : değerlendirme için her 50k adımda model kaydı
#   test_nepisode 1   : ortam belirlenimci (aynı rota, aynı SUMO seed'i); test bölümü tek koşu
#   OMP_NUM_THREADS 2 : 3 koşu aynı anda çalışırken işlemciyi paylaşmak için
HP="t_max=$T_MAX buffer_size=500 batch_size=32 save_model=True save_model_interval=50000 \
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
    OMP_NUM_THREADS=2 PYTHONPATH="$HOME/marl" $cmd > "$log" 2>&1 &
    sleep 15   # SUMO portlarının ve sonuç klasörlerinin çakışmaması için koşuları aralıklı başlat
  done
  wait
  [ -z "${DRY:-}" ] && echo "$(date +%H:%M) bitti: $alg"
done
