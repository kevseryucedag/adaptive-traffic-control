# Nihai deney sonuçları

Raporun Bölüm 7'sindeki ve Ek A'daki sabit zamanlı ve eşik tabanlı kontrol değerleri bu dosyalardan alınmıştır.
Deney matrisi: 3 senaryo × 2 kontrol türü × 3 seed = 18 koşu, her biri 3600 sn (19 Aralık 2026);
`python experiments/run_matrix.py` ile koşturulmuş, `python experiments/analyze.py` ile hesaplanmıştır.

| Dosya | İçerik | Raporda |
|---|---|---|
| `summary.md` | Trafik metrikleri, seed ortalaması ± std, sabite göre % iyileşme | Tablo 7.1 |
| `system.md` | Sistem metrikleri: gecikme, işlenen kayıt/sn, süreklilik | Tablo 7.3 |
| `run_metrics.csv` | Koşu başına tüm metrikler | Tablo 7.2, Ek A (`experiments/marl/plot_comparison.py --run-metrics`) |

Grafikler `docs/figures/` altındadır.
