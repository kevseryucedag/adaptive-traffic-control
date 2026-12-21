"""MARL karşılaştırma grafiği ve tablosu (Ek A): Sabit / Eşik tabanlı / MAPPO / QMIX / MADDPG.

- Sabit ve eşik tabanlı kontrol: ana deney matrisinin koşu metrikleri (run_metrics.csv, experiments/analyze.py çıktısı).
- MARL: eval.sh'nin yazdığı <alg>_<senaryo>_s<seed>_tripinfo.xml dosyaları; metrikler ana deneylerle aynı hesapla
  (experiments/tripinfo.py).
Değerler seed 11, 22, 33 üzerinden ortalama ± standart sapmadır. İyileşme sabit plana göre toplam gecikmedeki
azalmadır (pozitif = daha iyi).

Kullanım (repo kökünden):
  python experiments/marl/plot_comparison.py --run-metrics experiments/results/run_metrics.csv --eval <eval klasörü> \
      [--fig docs/figures/marl_comparison.png] [--md experiments/marl/comparison.md]
"""
import argparse
import csv
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))            # experiments/tripinfo.py
from tripinfo import summarize                  # noqa: E402

SCENARIOS = ["normal", "main-surge", "side-inflow"]
SEEDS = ["11", "22", "33"]
CONTROLS = ["fixed", "adaptive", "mappo", "qmix", "maddpg"]
LABELS = {"fixed": "Sabit", "adaptive": "Eşik tabanlı", "mappo": "MAPPO", "qmix": "QMIX", "maddpg": "MADDPG"}
# Kategorik renkler sabit sırayla (renk yöntemi izler, sırayı değil)
COLORS = {"fixed": "#257de0", "adaptive": "#f47230", "mappo": "#00b894", "qmix": "#f2a600", "maddpg": "#ee7fac"}
METRICS = [("avg_waiting_s", "Ortalama bekleme (sn)"),
           ("avg_travel_time_s", "Ortalama seyahat süresi (sn)"),
           ("avg_total_delay_s", "Ortalama toplam gecikme (sn)"),
           ("avg_stops", "Ortalama duruş sayısı"),
           ("avg_speed_mps", "Ortalama hız (m/s)"),
           ("throughput_veh_h", "Throughput (araç/sa)")]
NAME = re.compile(r"^(?P<alg>[a-z0-9]+)_(?P<sc>.+)_s(?P<seed>\d+)_tripinfo\.xml$")


def load(run_metrics, eval_dir, end_s):
    """data[(senaryo, kontrol)][metrik] -> seed başına değer listesi."""
    per_seed = {}
    with open(run_metrics, encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["control_mode"] in ("fixed", "adaptive") and r["seed"] in SEEDS and r["scenario"] in SCENARIOS:
                per_seed[(r["scenario"], r["control_mode"], r["seed"])] = {
                    k: float(r[k]) for k, _ in METRICS if r.get(k) not in (None, "")}
    for p in sorted(Path(eval_dir).expanduser().glob("*_tripinfo.xml")):
        m = NAME.match(p.name)
        if m and m["alg"] in CONTROLS and m["sc"] in SCENARIOS and m["seed"] in SEEDS:
            per_seed[(m["sc"], m["alg"], m["seed"])] = summarize(p, end_s)
    data = {}
    for (sc, ctl, _), vals in per_seed.items():
        d = data.setdefault((sc, ctl), {})
        for k, _ in METRICS:
            if vals.get(k) is not None:
                d.setdefault(k, []).append(vals[k])
    return data


def stats(vals):
    if not vals:
        return None, None
    return statistics.mean(vals), (statistics.stdev(vals) if len(vals) > 1 else 0.0)


def table(data):
    out = ["**Tablo A.2.** MARL karşılaştırması: trafik metrikleri (seed 11, 22, 33; ortalama ± std)", ""]
    for sc in SCENARIOS:
        ctls = [c for c in CONTROLS if (sc, c) in data]
        out += [f"*{sc}*", "", "| Metrik | " + " | ".join(LABELS[c] for c in ctls) + " |",
                "|---|" + "---|" * len(ctls)]
        for k, label in METRICS:
            cells = []
            for c in ctls:
                m, s = stats(data[(sc, c)].get(k))
                cells.append("—" if m is None else f"{m:.2f} ± {s:.2f}")
            out.append(f"| {label} | " + " | ".join(cells) + " |")
        base, _ = stats(data.get((sc, "fixed"), {}).get("avg_total_delay_s"))
        cells = []
        for c in ctls:
            m, _ = stats(data[(sc, c)].get("avg_total_delay_s"))
            cells.append("—" if c == "fixed" or m is None or not base else f"{(base - m) / base * 100:+.1f}")
        out.append("| Toplam gecikmede iyileşme (%, sabite göre) | " + " | ".join(cells) + " |")
        out.append("| Koşu sayısı | " + " | ".join(str(len(data[(sc, c)].get('avg_total_delay_s', []))) for c in ctls) + " |")
        out.append("")
    return "\n".join(out)


def figure(data, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    panels = [("avg_total_delay_s", "Ortalama toplam gecikme (sn)"), ("avg_waiting_s", "Ortalama bekleme (sn)")]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
    n = len(CONTROLS)
    width = 0.8 / n
    for ax, (key, title) in zip(axes, panels):
        top = 0.0
        for i, c in enumerate(CONTROLS):
            xs, ms, ss = [], [], []
            for j, sc in enumerate(SCENARIOS):
                m, s = stats(data.get((sc, c), {}).get(key))
                if m is not None:
                    xs.append(j - 0.4 + width * (i + 0.5)); ms.append(m); ss.append(s)
                    top = max(top, m + s)
            if not xs:
                continue
            ax.bar(xs, ms, width, color=COLORS[c], edgecolor="white", linewidth=1.5, label=LABELS[c], zorder=2)
            ax.errorbar(xs, ms, yerr=ss, fmt="none", ecolor="#666666", elinewidth=1, capsize=2, zorder=3)
            for x, m, s in zip(xs, ms, ss):
                ax.text(x, m + s + top * 0.012, f"{m:.0f}", ha="center", va="bottom", fontsize=7, color="#191919")
        ax.set_title(title, fontsize=11, color="#191919", loc="left")
        ax.set_xticks(range(len(SCENARIOS)), SCENARIOS)
        ax.set_ylim(0, top * 1.12 if top else 1)
        ax.grid(axis="y", color="#e5e5e5", linewidth=0.8, zorder=0)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.spines["left"].set_color("#bbbbbb"); ax.spines["bottom"].set_color("#bbbbbb")
        ax.tick_params(colors="#666666", labelsize=9)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=len(labels), frameon=False, fontsize=9,
               bbox_to_anchor=(0.5, 1.0))
    fig.text(0.5, 0.005, "Seed 11, 22, 33 ortalaması; hata çubukları standart sapma. Düşük değer daha iyidir.",
             ha="center", fontsize=8, color="#666666")
    fig.tight_layout(rect=(0, 0.03, 1, 0.93))
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=150)
    plt.close(fig)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run-metrics", required=True, help="ana deney matrisinin run_metrics.csv dosyası")
    p.add_argument("--eval", required=True, help="eval.sh çıktı klasörü (<alg>_<senaryo>_s<seed>_tripinfo.xml)")
    p.add_argument("--end", type=float, default=3600, help="koşu süresi (sn), throughput için")
    p.add_argument("--fig", default="docs/figures/marl_comparison.png")
    p.add_argument("--md", default="experiments/marl/comparison.md")
    a = p.parse_args()
    data = load(a.run_metrics, a.eval, a.end)
    md = table(data)
    Path(a.md).parent.mkdir(parents=True, exist_ok=True)
    Path(a.md).write_text(md + "\n", encoding="utf-8")
    figure(data, a.fig)
    print(md)
    print(f"\nTablo: {a.md}\nŞekil: {a.fig}")


if __name__ == "__main__":
    main()
