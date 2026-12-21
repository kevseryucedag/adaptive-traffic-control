#!/usr/bin/env bash
# QMIX / MADDPG / MAPPO eğitimi (İnegöl ağı): her senaryo için ayrı eğitim, eğitim rotaları seed 11.
# QMIX ve MADDPG koşuları (algoritma × senaryo) aynı anda arka planda çalışır. MAPPO her koşuda birden çok ortamı
# paralel çalıştırdığı için senaryoları sırayla eğitir (bellek: ~4 SUMO + 1 eğitim süreci).
#
# Kullanım (WSL, ~/marl kurulu; README.md):
#   bash train.sh                    # qmix + maddpg, 3 senaryo = 6 koşu
#   bash train.sh maddpg             # yalnızca maddpg
#   bash train.sh mappo              # mappo, 3 senaryo sırayla
#   DRY=1 bash train.sh              # komutları yalnızca yazdır
#   T_MAX=2000 bash train.sh qmix    # kısa deneme
# Kayıtlar: ~/marl/logs/<alg>_<senaryo>.log  ·  Modeller: ~/marl/results/<alg>_<senaryo>/models/ (eval.sh okur)
set -u

ALGS=${*:-"qmix maddpg"}
SCENARIOS=${SCENARIOS:-"normal main-surge side-inflow"}
SEED=${TRAIN_SEED:-11}
T_MAX=${T_MAX:-150000}
DATA=${DATA:-$HOME/marl/inegol}          # inegol.net.xml + <senaryo>/<senaryo>_seed<N>.rou.xml (+ .flows.xml)
LOGS=${LOGS:-$HOME/marl/logs}
EPYMARL=${EPYMARL:-$HOME/marl/epymarl}
RESULTS=${RESULTS:-$HOME/marl/results}    # her koşu kendi klasörüne: <alg>_<senaryo>/models/...

# Hiperparametreler (EPyMARL varsayılanlarından farklı olanlar):
#   t_max 150000      : 3600 sn'lik bölüm = 720 adım → ~210 bölüm
#   train_iters 5     : bölüm başına 5 öğrenme adımı (EPyMARL'da 1; README'deki run.py düzeltmesi gerekir)
#   batch_size 16     : öğrenme adımı başına 16 bölüm (varsayılan 32); 5 × 16 ile bölüm süresi ~25 → ~45 sn
#                       → ~1050 öğrenme adımı (varsayılan ayarlarla ~210 olurdu)
#   buffer_size 250   : varsayılan QMIX 5000 / MADDPG 50000 bölüm; tüm eğitim (~210 bölüm) sığar, bellek ~1 GB/koşu
#   save_model_interval 11520 = 16 bölüm × 720 adım: eğitim 209. bölümde (150480 adım) biter; kayıtlar 1., 17., …,
#                       209. bölümde olur, son model kaydedilir
#   test_nepisode 1   : ortam belirlenimci (aynı rota, aynı SUMO seed'i); test bölümü tek koşu
#   OMP_NUM_THREADS 1 : 6 koşu aynı anda çalışırken işlemciyi paylaşmak için
HP="t_max=$T_MAX train_iters=5 batch_size=16 buffer_size=250 save_model=True save_model_interval=11520 \
test_interval=20000 test_nepisode=1 log_interval=10000 runner_log_interval=10000 learner_log_interval=10000"

# MAPPO (on-policy): her güncelleme, aynı anda çalışan batch_size_run bölümün verisiyle yapılır ve bellek boşaltılır
# (buffer_size = batch_size = batch_size_run). Bölüm başına öğrenme adımı 1'dir; MAPPO her güncellemede kendi içinde
# 4 tur (epochs) yapar. batch_size_run 4 (varsayılan 10): 4 çekirdek / ~7 GB bellekte 4 SUMO aynı anda.
#   t_max aynı (150000): ~210 bölüm → ~52 güncelleme × 4 tur
#   save_model_interval 37440 = 13 tur × 2880 adım: eğitim 53 turda (152640 adım) biter; kayıtlar 1, 14, 27, 40 ve
#   53. turda olur, son model kaydedilir (50000 ile son kayıt 106560. adımda kalıyordu)
HP_MAPPO="t_max=$T_MAX runner=parallel batch_size_run=4 buffer_size=4 batch_size=4 train_iters=1 save_model=True \
save_model_interval=37440 test_interval=20000 test_nepisode=4 log_interval=10000 runner_log_interval=10000 \
learner_log_interval=10000"

mkdir -p "$LOGS"
[ -z "${DRY:-}" ] && source "$HOME/marl/.venv/bin/activate"
cd "$EPYMARL" || exit 1

for alg in $ALGS; do
  for sc in $SCENARIOS; do
    rou="$DATA/$sc/${sc}_seed${SEED}.rou.xml"
    flows="$DATA/$sc/${sc}_seed${SEED}.flows.xml"
    routes="$rou"; [ -f "$flows" ] && routes="$rou,$flows"
    log="$LOGS/${alg}_${sc}.log"
    hp="$HP"; [ "$alg" = mappo ] && hp="$HP_MAPPO"
    cmd="python src/main.py --config=$alg --env-config=sumo with env_args.net_file=$DATA/inegol.net.xml \
env_args.route_file=$routes label=${alg}_${sc} local_results_path=$RESULTS/${alg}_${sc} $hp"
    if [ -n "${DRY:-}" ]; then
      echo "$cmd"; echo
      continue
    fi
    [ -f "$rou" ] || { echo "rota dosyası yok: $rou"; exit 1; }
    echo "$(date +%H:%M) başladı: $alg $sc  → $log"
    if [ "$alg" = mappo ]; then
      OMP_NUM_THREADS=1 PYTHONPATH="$HOME/marl" $cmd > "$log" 2>&1   # sırayla (bellek)
      echo "$(date +%H:%M) bitti: $alg $sc"
    else
      OMP_NUM_THREADS=1 PYTHONPATH="$HOME/marl" $cmd > "$log" 2>&1 &
      sleep 15   # SUMO portlarının ve sonuç klasörlerinin çakışmaması için koşuları aralıklı başlat
    fi
  done
done
wait
[ -z "${DRY:-}" ] && echo "$(date +%H:%M) bitti: $ALGS"
