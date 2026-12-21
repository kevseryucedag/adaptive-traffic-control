#!/usr/bin/env bash
# Eğitilmiş MARL modellerinin değerlendirmesi (İnegöl ağı): her algoritma × senaryo için son kaydedilen model,
# ana deneylerle aynı rota dosyaları ve SUMO seed'leriyle (11, 22, 33) birer bölüm çalıştırılır. Her bölümün SUMO
# tripinfo çıktısı yazılır; metrikler eval_summary.py ile ana deneylerdeki gibi hesaplanır (experiments/tripinfo.py).
#
# Kullanım (WSL, ~/marl kurulu; README.md):
#   bash eval.sh                       # qmix maddpg mappo × 3 senaryo × 3 seed (bulunan modeller)
#   bash eval.sh mappo                 # yalnızca mappo
#   SCENARIOS=side-inflow bash eval.sh # tek senaryo
#   DRY=1 bash eval.sh                 # komutları yalnızca yazdır
# Modeller: $RESULTS/<alg>_<senaryo>/models/<çalıştırma>/<adım>/ (train.sh yazar)
# Çıktılar: $OUT/<alg>_<senaryo>_s<seed>_tripinfo.xml, kayıtlar $OUT/logs/
set -u

ALGS=${*:-"qmix maddpg mappo"}
SCENARIOS=${SCENARIOS:-"normal main-surge side-inflow"}
SEEDS=${SEEDS:-"11 22 33"}
DATA=${DATA:-$HOME/marl/inegol}
RESULTS=${RESULTS:-$HOME/marl/results}
OUT=${OUT:-$HOME/marl/eval}
EPYMARL=${EPYMARL:-$HOME/marl/epymarl}

mkdir -p "$OUT/logs"
[ -z "${DRY:-}" ] && source "$HOME/marl/.venv/bin/activate"
cd "$EPYMARL" || exit 1

for alg in $ALGS; do
  for sc in $SCENARIOS; do
    ckpt=$(ls -td "$RESULTS/${alg}_${sc}"/models/*/ 2>/dev/null | head -1)
    if [ -z "$ckpt" ]; then echo "model yok, atlandı: $alg $sc ($RESULTS/${alg}_${sc}/models)"; continue; fi
    for seed in $SEEDS; do
      rou="$DATA/$sc/${sc}_seed${seed}.rou.xml"
      flows="$DATA/$sc/${sc}_seed${seed}.flows.xml"
      routes="$rou"; [ -f "$flows" ] && routes="$rou,$flows"
      trip="$OUT/${alg}_${sc}_s${seed}_tripinfo.xml"
      sumo_cmd="--tripinfo-output $trip --tripinfo-output.write-unfinished true --tripinfo-output.write-undeparted true"
      # Değerlendirme tek ortamla (episode runner) yapılır: tek SUMO, tek tripinfo dosyası.
      # buffer_size=1: değerlendirmede deneyim belleği kullanılmaz; MADDPG'nin büyük belleği aksi halde süreci öldürüyor.
      args=(--config="$alg" --env-config=sumo with env_args.net_file="$DATA/inegol.net.xml"
            env_args.route_file="$routes" env_args.sumo_seed="$seed" "env_args.additional_sumo_cmd='$sumo_cmd'"
            checkpoint_path="$ckpt" evaluate=True test_nepisode=1 runner=episode batch_size_run=1 buffer_size=1
            save_model=False local_results_path="$OUT/runs")
      if [ -n "${DRY:-}" ]; then echo "python src/main.py ${args[*]}"; echo; continue; fi
      [ -f "$rou" ] || { echo "rota dosyası yok: $rou"; exit 1; }
      log="$OUT/logs/${alg}_${sc}_s${seed}.log"
      echo "$(date +%H:%M) $alg $sc seed $seed  (model: $ckpt)"
      OMP_NUM_THREADS=1 PYTHONPATH="$HOME/marl" python src/main.py "${args[@]}" > "$log" 2>&1 \
        || echo "  HATA: $log"
      [ -s "$trip" ] || echo "  tripinfo yazılmadı: $trip"
    done
  done
done
[ -z "${DRY:-}" ] && echo "bitti. Özet: python $(dirname "$0")/eval_summary.py --out $OUT"
