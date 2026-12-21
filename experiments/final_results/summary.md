# Trafik metrikleri: sabit / adaptif (seed ortalaması ± std)

İyileşme % = (sabit − adaptif) / sabit × 100; throughput ve hızda (adaptif − sabit) / sabit × 100. Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir.

## main-surge (koşu: sabit 3, adaptif 3)

| Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---|---|
| Ortalama bekleme (sn) | 151.90 ± 32.32 | 128.40 ± 22.75 | +15.5 |
| Ortalama kuyruk (araç) | 3.29 ± 0.41 | 3.25 ± 0.40 | +1.2 |
| Ortalama seyahat süresi (sn) | 253.52 ± 38.69 | 223.06 ± 25.22 | +12.0 |
| Throughput (araç/sa) | 436.00 ± 9.00 | 435.67 ± 8.62 | -0.1 |
| Ortalama hız (m/s) | 4.52 ± 0.62 | 5.07 ± 0.47 | +12.3 |
| Ortalama duruş sayısı | 3.23 ± 0.46 | 2.71 ± 0.28 | +16.1 |
| Ortalama zaman kaybı (sn) | 197.55 ± 37.48 | 167.90 ± 24.76 | +15.0 |
| Ortalama ağa giriş gecikmesi (sn) | 9.07 ± 5.83 | 1.34 ± 1.63 | +85.3 |
| Ortalama toplam gecikme (zaman kaybı + giriş gecikmesi) (sn) | 206.62 ± 43.28 | 169.23 ± 26.32 | +18.1 |

## normal (koşu: sabit 3, adaptif 3)

| Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---|---|
| Ortalama bekleme (sn) | 33.42 ± 2.28 | 33.20 ± 2.23 | +0.7 |
| Ortalama kuyruk (araç) | 0.60 ± 0.02 | 0.60 ± 0.02 | +0.2 |
| Ortalama seyahat süresi (sn) | 108.32 ± 3.91 | 107.89 ± 3.64 | +0.4 |
| Throughput (araç/sa) | 291.33 ± 1.15 | 291.67 ± 0.58 | +0.1 |
| Ortalama hız (m/s) | 8.57 ± 0.14 | 8.60 ± 0.15 | +0.3 |
| Ortalama duruş sayısı | 1.24 ± 0.08 | 1.22 ± 0.07 | +1.5 |
| Ortalama zaman kaybı (sn) | 57.25 ± 3.24 | 56.85 ± 3.02 | +0.7 |
| Ortalama ağa giriş gecikmesi (sn) | 0.02 ± 0.03 | 0.11 ± 0.15 | -560.0 |
| Ortalama toplam gecikme (zaman kaybı + giriş gecikmesi) (sn) | 57.27 ± 3.21 | 56.95 ± 3.09 | +0.5 |

## side-inflow (koşu: sabit 3, adaptif 3)

| Metrik | Sabit | Adaptif | İyileşme % |
|---|---|---|---|
| Ortalama bekleme (sn) | 51.07 ± 17.05 | 37.87 ± 5.76 | +25.8 |
| Ortalama kuyruk (araç) | 1.33 ± 0.35 | 1.08 ± 0.15 | +18.9 |
| Ortalama seyahat süresi (sn) | 117.76 ± 21.79 | 100.99 ± 7.07 | +14.2 |
| Throughput (araç/sa) | 399.67 ± 11.93 | 399.67 ± 11.15 | +0.0 |
| Ortalama hız (m/s) | 6.53 ± 1.27 | 7.40 ± 0.54 | +13.4 |
| Ortalama duruş sayısı | 1.63 ± 0.43 | 1.31 ± 0.14 | +19.8 |
| Ortalama zaman kaybı (sn) | 77.09 ± 21.58 | 60.85 ± 7.50 | +21.1 |
| Ortalama ağa giriş gecikmesi (sn) | 0.72 ± 0.59 | 0.18 ± 0.25 | +75.3 |
| Ortalama toplam gecikme (zaman kaybı + giriş gecikmesi) (sn) | 77.81 ± 22.13 | 61.03 ± 7.72 | +21.6 |
