# MARL karşılaştırması (seed 11, 22, 33; ortalama ± std)

İnegöl ağı, 3600 sn. Sabit ve eşik tabanlı: ana deney matrisi (`experiments/analyze.py`). MAPPO, QMIX, MADDPG: her senaryo
için seed 11 rotalarıyla ayrı eğitim (~150 bin adım), son kaydedilen modelle değerlendirme (`eval.sh`). Seed 11 eğitim
trafiği, 22 ve 33 modelin görmediği trafiktir. Tüm metrikler SUMO tripinfo çıktısından (`experiments/tripinfo.py`).
Üretim: `python experiments/marl/eval_summary.py --out ~/marl/eval --md experiments/marl/results.md`

## normal

| Metrik | Sabit | Eşik tabanlı | MAPPO | QMIX | MADDPG |
|---|---|---|---|---|---|
| Ortalama bekleme (sn) | 33.42 ± 2.28 | 33.20 ± 2.23 | 36.79 ± 1.89 | 32.31 ± 5.62 | 153.20 ± 62.32 |
| Ortalama seyahat süresi (sn) | 108.32 ± 3.91 | 107.89 ± 3.64 | 113.35 ± 1.34 | 110.28 ± 4.06 | 228.29 ± 63.12 |
| Ortalama toplam gecikme (sn) | 57.27 ± 3.21 | 56.95 ± 3.09 | 62.38 ± 1.55 | 59.42 ± 4.71 | 177.91 ± 62.81 |
| Ortalama duruş sayısı | 1.24 ± 0.08 | 1.22 ± 0.07 | 1.43 ± 0.05 | 1.58 ± 0.04 | 1.60 ± 0.23 |
| Ortalama hız (m/s) | 8.57 ± 0.14 | 8.60 ± 0.15 | 8.20 ± 0.16 | 8.42 ± 0.47 | 4.11 ± 1.13 |
| Throughput (araç/sa) | 291.33 ± 1.15 | 291.67 ± 0.58 | 291.00 ± 2.00 | 289.33 ± 3.06 | 270.33 ± 14.19 |

Koşu sayısı: Sabit 3, Eşik tabanlı 3, MAPPO 3, QMIX 3, MADDPG 3

## main-surge

| Metrik | Sabit | Eşik tabanlı | MAPPO | QMIX | MADDPG |
|---|---|---|---|---|---|
| Ortalama bekleme (sn) | 151.90 ± 32.32 | 128.40 ± 22.75 | 94.01 ± 36.89 | 153.64 ± 16.92 | 157.61 ± 56.35 |
| Ortalama seyahat süresi (sn) | 253.52 ± 38.69 | 223.06 ± 25.22 | 191.71 ± 52.66 | 259.20 ± 18.17 | 246.06 ± 58.44 |
| Ortalama toplam gecikme (sn) | 206.62 ± 43.28 | 169.23 ± 26.32 | 137.58 ± 49.90 | 206.65 ± 21.72 | 197.75 ± 63.14 |
| Ortalama duruş sayısı | 3.23 ± 0.46 | 2.71 ± 0.28 | 2.95 ± 1.19 | 3.40 ± 0.47 | 2.15 ± 0.39 |
| Ortalama hız (m/s) | 4.52 ± 0.62 | 5.07 ± 0.47 | 6.03 ± 1.56 | 4.26 ± 0.37 | 4.63 ± 1.11 |
| Throughput (araç/sa) | 436.00 ± 9.00 | 435.67 ± 8.62 | 431.00 ± 10.44 | 428.33 ± 14.36 | 423.00 ± 7.21 |

Koşu sayısı: Sabit 3, Eşik tabanlı 3, MAPPO 3, QMIX 3, MADDPG 3

## side-inflow

| Metrik | Sabit | Eşik tabanlı | MAPPO | QMIX | MADDPG |
|---|---|---|---|---|---|
| Ortalama bekleme (sn) | 51.07 ± 17.05 | 37.87 ± 5.76 | 28.62 ± 0.86 | 14.99 ± 0.24 | 70.64 ± 61.44 |
| Ortalama seyahat süresi (sn) | 117.76 ± 21.79 | 100.99 ± 7.07 | 90.26 ± 1.46 | 76.64 ± 0.32 | 139.23 ± 75.21 |
| Ortalama toplam gecikme (sn) | 77.81 ± 22.13 | 61.03 ± 7.72 | 50.42 ± 1.12 | 36.49 ± 0.28 | 108.25 ± 90.70 |
| Ortalama duruş sayısı | 1.63 ± 0.43 | 1.31 ± 0.14 | 1.26 ± 0.07 | 1.18 ± 0.04 | 1.84 ± 1.11 |
| Ortalama hız (m/s) | 6.53 ± 1.27 | 7.40 ± 0.54 | 8.23 ± 0.13 | 9.74 ± 0.04 | 6.37 ± 2.41 |
| Throughput (araç/sa) | 399.67 ± 11.93 | 399.67 ± 11.15 | 396.00 ± 14.00 | 400.33 ± 10.79 | 395.00 ± 14.00 |

Koşu sayısı: Sabit 3, Eşik tabanlı 3, MAPPO 3, QMIX 3, MADDPG 3

