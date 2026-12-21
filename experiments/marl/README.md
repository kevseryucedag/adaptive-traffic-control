# MARL karşılaştırması (ek puan)

Eşik tabanlı kontrolü çok ajanlı pekiştirmeli öğrenme (MAPPO, QMIX, MADDPG) ile karşılaştırmak için ayrı bir deney
düzeni. Ana sistemden (Kafka, Spark, karar servisi) bağımsızdır; SUMO'yu doğrudan sumo-rl ile çalıştırır.

- **Ortam:** [sumo-rl](https://github.com/LucasAlegre/sumo-rl) — her trafik ışığı bir ajan. Gözlem, aksiyon ve ödül
  sumo-rl varsayılanlarıdır (gözlem: faz + şerit yoğunluğu + şerit kuyruğu; aksiyon: sonraki yeşil faz, 5 sn'de bir;
  ödül: bekleme süresindeki azalma).
- **Algoritmalar:** [EPyMARL](https://github.com/uoe-agents/epymarl) (MAPPO, QMIX, MADDPG aynı çatıda).
- `marl_env.py`: sumo-rl ortamını EPyMARL'ın `gymma` arayüzüne bağlar (`marl_env:SumoMA-v0`).
- `sumo.yaml`: EPyMARL ortam ayarları (ağ, rota, süre, seed, test ve kayıt aralıkları).

## Kurulum (WSL Ubuntu 26.04)

Sistem Python'u 3.14 olabilir; EPyMARL için ayrı bir Python 3.11 ortamı kullanılır. SUMO 1.28 de bu ortamın içine
pip ile kurulur (sistemde `apt` ile 1.28 kuruluysa o da kullanılabilir; sürüm aynı olmalıdır). Klasör Linux tarafında olmalıdır
(`/mnt/c` altında eğitim yavaşlar).

```bash
# 1. uv ve Python 3.11 ortamı
curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.local/bin/env
mkdir -p ~/marl && cd ~/marl && uv venv --python 3.11 .venv
source ~/marl/.venv/bin/activate

# WSL'de çok sayıda eşzamanlı indirme zaman aşımına düşebilir
export UV_CONCURRENT_DOWNLOADS=2 UV_HTTP_TIMEOUT=180

# SUMO 1.28, ortamın içine (sürüm sabit; SUMO'nun PPA'sı artık 1.29 kuruyor).
# SUMO_HOME, ortam her etkinleştirildiğinde ayarlanır.
uv pip install "eclipse-sumo==1.28.0"
echo 'export SUMO_HOME=$(python -c "import sumo; print(sumo.SUMO_HOME)")' >> ~/marl/.venv/bin/activate
source ~/marl/.venv/bin/activate
sumo --version | head -1        # Eclipse SUMO sumo 1.28.0

# 2. EPyMARL (sabit sürüm)
git clone https://github.com/uoe-agents/epymarl.git && git -C epymarl checkout fe272a3

# 3. PyTorch (yalnızca CPU) ve EPyMARL gereksinimleri
#    (requirements.txt'teki PyYAML==5.3.1 Python 3.11'de kurulmaz; güncel PyYAML kurulur)
uv pip install torch torchvision --index-url https://download.pytorch.org/whl/cpu
grep -viE '^(pyyaml|torch|torchvision)' epymarl/requirements.txt > req.txt && uv pip install -r req.txt pyyaml

# 4. sumo-rl (pettingzoo 1.25+ ile uyumsuz: agent_selector hatası → 1.24.3)
uv pip install sumo-rl "pettingzoo==1.24.3" "traci==1.28.0" "sumolib==1.28.0"

# 5. EPyMARL smaclite'ı her zaman içe aktarıyor; kurulu değilse atlanması için tek satır düzeltme
sed -i 's/^from \.smaclite_wrapper import SMACliteWrapper$/try:\n    from .smaclite_wrapper import SMACliteWrapper\nexcept ImportError:  # smaclite kurulu degil, kullanmiyoruz\n    SMACliteWrapper = None/' epymarl/src/envs/__init__.py

# 6. EPyMARL bölüm başına tek öğrenme adımı atar; 720 adımlık bölümlerde bu çok az kalır.
#    train_iters ayarıyla bölüm başına birden çok öğrenme adımı (sumo.yaml'da train_iters)
sed -i 's/^        if buffer.can_sample(args.batch_size):$/        for _ in range(getattr(args, "train_iters", 1) if buffer.can_sample(args.batch_size) else 0):  # bolum basina egitim adimi/' epymarl/src/run.py

# 7. Bu klasördeki dosyalar. REPO: reponun WSL'deki yolu, kendi klonunuzun yolunu yazın
#    (Windows'taki C:\dev\adaptive-traffic-control → WSL'de /mnt/c/dev/adaptive-traffic-control)
REPO=/mnt/c/dev/adaptive-traffic-control
cp $REPO/experiments/marl/marl_env.py ~/marl/
cp $REPO/experiments/marl/sumo.yaml ~/marl/epymarl/src/config/envs/
```

Kontrol:

```bash
python -c "import torch, sumo_rl, gymnasium, sacred, pettingzoo; print(torch.__version__, gymnasium.__version__, pettingzoo.__version__)"
```

Test edilen sürümler: Python 3.11.18, torch 2.16.0+cpu, gymnasium 1.4.0, pettingzoo 1.24.3, sumo-rl 1.4.5,
sacred 0.8.7, traci/sumolib 1.28.0.

## Deneme (sumo-rl'ün 2×2 örnek ağı, ~3 dk)

`net_file` ve `route_file` verilmezse sumo-rl'ün 2×2 örnek ağı kullanılır. `--config` ile algoritma seçilir
(`qmix`, `maddpg`, `mappo`):

```bash
source ~/marl/.venv/bin/activate && cd ~/marl/epymarl
PYTHONPATH=$HOME/marl python src/main.py --config=qmix --env-config=sumo with \
  env_args.time_limit=60 env_args.num_seconds=300 t_max=2000 batch_size=4 buffer_size=50 \
  test_interval=1000 log_interval=500 runner_log_interval=500 learner_log_interval=500 save_model=False
```

Beklenen: `Recent Stats` satırlarında `return_mean`, `test_return_mean` ve sonda `Finished Training`.
QMIX ve MADDPG bu ayarlarla çalıştırılmıştır (her biri ~2,5 dk).

## Eğitim (İnegöl ağı)

```bash
# Ağ ve rotalar (bir kez; /mnt/c'den her bölümde okumak yavaş olduğu için Linux tarafına kopyalanır)
R=$REPO/sim                      # REPO: Kurulum 7. adım
for sc in normal main-surge side-inflow; do
  mkdir -p ~/marl/inegol/$sc && cp $R/scenarios/$sc/${sc}_seed*.rou.xml ~/marl/inegol/$sc/
  cp $R/scenarios/$sc/${sc}_seed*.flows.xml ~/marl/inegol/$sc/ 2>/dev/null
done
cp $R/network/inegol.net.xml ~/marl/inegol/

# Betikleri Linux tarafına kopyalayın: eğitim sürerken repoda dal değiştirmek betiği etkilemez
cp $REPO/experiments/marl/{train.sh,eval.sh,eval_summary.py} ~/marl/
cp $REPO/experiments/marl/sumo.yaml ~/marl/epymarl/src/config/envs/

# QMIX + MADDPG × 3 senaryo = 6 koşu aynı anda, arka planda (~3–3,5 saat)
mkdir -p ~/marl/logs
nohup bash ~/marl/train.sh > ~/marl/logs/train.log 2>&1 &
# MAPPO: 3 senaryo sırayla (her biri ~12 dk; 4 çekirdek / 7 GB bellekte ölçüldü)
nohup bash ~/marl/train.sh mappo > ~/marl/logs/train_mappo.log 2>&1 &
tail -f ~/marl/logs/<alg>_<senaryo>.log      # ilerleme (t_env, return_mean, test_return_mean)

# Bitince: son modelin kaydedildiğini kontrol edin (QMIX/MADDPG 150480, MAPPO 152640)
ls ~/marl/results/<alg>_<senaryo>/models/*/
```

Hiperparametreler ve gerekçeleri `train.sh` içindedir. Önemli olan: EPyMARL bölüm başına tek öğrenme adımı atar; 720 adımlık
bölümlerle 150k adımda yalnızca ~210 öğrenme adımı olurdu. `train_iters=5` ve `batch_size=16` ile ~1050 öğrenme adımı
yapılır; bölüm süresi ~25 sn'den ~45 sn'ye çıkar (MADDPG ile ölçüldü).

MAPPO on-policy olduğu için ayarları farklıdır: her güncelleme aynı anda çalışan 4 bölümün verisiyle yapılır
(`runner=parallel batch_size_run=4`), bölüm başına öğrenme adımı 1'dir ve MAPPO her güncellemede kendi içinde 4 tur
yapar. Kayıt aralıkları son modelin kaydedileceği şekilde seçilmiştir (QMIX/MADDPG 11520 = 16 bölüm, MAPPO 37440 = 13 tur);
aksi halde son kayıt eğitimin ortasında kalabilir.

**Adil karşılaştırma ayarları** (`sumo.yaml`): sarı süre 4 sn, en az yeşil süre 10 sn, en çok yeşil süre 60 sn ve takılan
araçların 300 sn sonra ışınlanması ana deneylerle aynıdır (sumo-rl varsayılanları 2 / 5 / 50 sn ve ışınlanma kapalı).

## Değerlendirme

Her algoritma × senaryo için son kaydedilen model, ana deneylerle aynı rota dosyaları ve SUMO seed'leriyle (11, 22, 33)
birer bölüm çalıştırılır; SUMO tripinfo çıktısından ana deneylerle aynı metrikler hesaplanır (`experiments/tripinfo.py`).

```bash
bash ~/marl/eval.sh                 # bulunan tüm modeller (qmix maddpg mappo × 3 senaryo × 3 seed); bölüm başına ~20 sn
bash ~/marl/eval.sh mappo           # yalnızca mappo
# Tablo: sabit ve eşik tabanlı kontrol experiments/final_results/run_metrics.csv'den eklenir (raporun 18 koşusu)
python $REPO/experiments/marl/eval_summary.py --out ~/marl/eval --md $REPO/experiments/marl/results.md
# Şekil A.1 (rapor): sabit/eşik/MAPPO/QMIX/MADDPG toplam gecikme ve bekleme grafiği
python $REPO/experiments/marl/plot_comparison.py --run-metrics $REPO/experiments/final_results/run_metrics.csv \
  --eval ~/marl/eval --fig $REPO/docs/figures/marl_comparison.png --md /tmp/comparison.md
```

Değerlendirme tek ortamla yapılır (`runner=episode`); deneyim belleği kullanılmaz (`buffer_size=1`, MADDPG'nin belleği
aksi halde süreci durdurur). Sonuçlar: [`results.md`](results.md). Seed 11 eğitim trafiğidir; 22 ve 33 modelin görmediği
trafiktir.

## Notlar

- `Retrying in 1 seconds` satırları normaldir: sumo-rl her bölümde SUMO'yu yeniden başlatır.
- Sacred, ayar dosyasında olmayan yeni bir `env_args` anahtarını kabul etmez (`ConfigAddedError`); yeni ayarlar
  önce `sumo.yaml`'a eklenmelidir.
- `env_args.time_limit` = `num_seconds` / `delta_time` olmalıdır (3600 sn ve 5 sn → 720).
- Deneyim belleği bölüm sayısı × `time_limit` boyutunda ayrılır; uzun bölümlerde `buffer_size` küçük tutulmalıdır.
- 2×2 örnek ağda bir bölüm (300 sn) ~3 sn sürer; İnegöl ağında 3600 sn'lik bir bölümün ~1 dk sürmesi beklenir.
- Modeller `~/marl/results/<alg>_<senaryo>/`, değerlendirme çıktıları `~/marl/eval/` altına yazılır (repoya girmez).
