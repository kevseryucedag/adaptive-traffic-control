# MARL karşılaştırması (ek puan)

Eşik tabanlı kontrolü çok ajanlı pekiştirmeli öğrenme (MAPPO, QMIX, MADDPG) ile karşılaştırmak için ayrı bir deney
düzeni. Ana sistemden (Kafka, Spark, karar servisi) bağımsızdır; SUMO'yu doğrudan sumo-rl ile çalıştırır.

- **Ortam:** [sumo-rl](https://github.com/LucasAlegre/sumo-rl) — her trafik ışığı bir ajan. Gözlem, aksiyon ve ödül
  sumo-rl varsayılanlarıdır (gözlem: faz + şerit yoğunluğu + şerit kuyruğu; aksiyon: sonraki yeşil faz, 5 sn'de bir;
  ödül: bekleme süresindeki azalma).
- **Algoritmalar:** [EPyMARL](https://github.com/uoe-agents/epymarl) (MAPPO, QMIX, MADDPG aynı çatıda).
- `marl_env.py`: sumo-rl ortamını EPyMARL'ın `gymma` arayüzüne bağlar (`marl_env:SumoMA-v0`).
- `sumo.yaml`: EPyMARL ortam ayarları (ağ, rota, süre, seed, test ve kayıt aralıkları).

## Kurulum (WSL Ubuntu, SUMO 1.28 kurulu, `SUMO_HOME` tanımlı)

Sistem Python'u 3.14 olabilir; EPyMARL için ayrı bir Python 3.11 ortamı kullanılır. Klasör Linux tarafında olmalıdır
(`/mnt/c` altında eğitim yavaşlar).

```bash
# 1. uv ve Python 3.11 ortamı
curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.local/bin/env
mkdir -p ~/marl && cd ~/marl && uv venv --python 3.11 .venv
source ~/marl/.venv/bin/activate

# WSL'de çok sayıda eşzamanlı indirme zaman aşımına düşebilir
export UV_CONCURRENT_DOWNLOADS=2 UV_HTTP_TIMEOUT=180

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

# 6. Bu klasördeki dosyalar (REPO: reponun WSL'deki yolu)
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

## Notlar

- `Retrying in 1 seconds` satırları normaldir: sumo-rl her bölümde SUMO'yu yeniden başlatır.
- Sacred, ayar dosyasında olmayan yeni bir `env_args` anahtarını kabul etmez (`ConfigAddedError`); yeni ayarlar
  önce `sumo.yaml`'a eklenmelidir.
- `env_args.time_limit` = `num_seconds` / `delta_time` olmalıdır (3600 sn ve 5 sn → 720).
- Deneyim belleği bölüm sayısı × `time_limit` boyutunda ayrılır; uzun bölümlerde `buffer_size` küçük tutulmalıdır.
- 2×2 örnek ağda bir bölüm (300 sn) ~3 sn sürer; İnegöl ağında 3600 sn'lik bir bölümün ~1 dk sürmesi beklenir.
- Sonuçlar `~/marl/epymarl/results/` altına yazılır (repoya girmez).

## İnegöl ağı

Yapılacak: İnegöl ağı ve side-inflow rotalarıyla eğitim, seed 11/22/33 değerlendirmesi ve `experiments/tripinfo.py` ile
ana deneylerle aynı metrikler.
