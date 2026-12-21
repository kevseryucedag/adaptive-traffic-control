"""MARL değerlendirme özeti: tripinfo çıktılarından ana deneylerle aynı metrikler (experiments/tripinfo.py).

eval.sh'nin yazdığı <alg>_<senaryo>_s<seed>_tripinfo.xml dosyalarını okur, algoritma × senaryo için seed ortalaması
± std hesaplar. --baseline dosyası varsa (analyze.py çıktısı run_metrics.csv) sabit ve eşik tabanlı adaptif kontrolün
aynı seed'lerdeki değerlerini de tabloya ekler (varsayılan: raporun nihai sonuçları, experiments/final_results/).

Kullanım (repo kökünden ya da WSL'den):
  python experiments/marl/eval_summary.py --out ~/marl/eval [--md experiments/marl/results.md]
"""
import argparse
import csv
import re
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))           # experiments/tripinfo.py
from tripinfo import summarize                  # noqa: E402

METRICS = [("avg_waiting_s", "Ortalama bekleme (sn)"),
           ("avg_travel_time_s", "Ortalama seyahat süresi (sn)"),
           ("avg_total_delay_s", "Ortalama toplam gecikme (sn)"),
           ("avg_stops", "Ortalama duruş sayısı"),
           ("avg_speed_mps", "Ortalama hız (m/s)"),
           ("throughput_veh_h", "Throughput (araç/sa)")]
SCENARIOS = ["normal", "main-surge", "side-inflow"]
CONTROLS = ["fixed", "adaptive", "mappo", "qmix", "maddpg"]
LABELS = {"fixed": "Sabit", "adaptive": "Eşik tabanlı", "mappo": "MAPPO", "qmix": "QMIX", "maddpg": "MADDPG"}
NAME = re.compile(r"^(?P<alg>[a-z0-9]+)_(?P<sc>.+)_s(?P<seed>\d+)_tripinfo\.xml$")


def fmt(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return "—"
    m = statistics.mean(vals)
    return f"{m:.2f} ± {statistics.stdev(vals):.2f}" if len(vals) > 1 else f"{m:.2f}"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default=str(Path.home() / "marl" / "eval"), help="eval.sh çıktı klasörü")
    p.add_argument("--baseline", default=str(HERE.parent / "final_results" / "run_metrics.csv"),
                   help="ana deneylerin koşu metrikleri (analyze.py; yeni koşular için experiments/results/run_metrics.csv)")
    p.add_argument("--end", type=float, default=3600, help="bölüm süresi (sim s)")
    p.add_argument("--md", help="tabloyu bu markdown dosyasına da yaz")
    a = p.parse_args()

    data = {}                                    # (kontrol, senaryo) -> {seed: metrikler}
    for f in sorted(Path(a.out).glob("*_tripinfo.xml")):
        m = NAME.match(f.name)
        if m:
            data.setdefault((m["alg"], m["sc"]), {})[int(m["seed"])] = summarize(f, end_s=a.end)
    if not data:
        sys.exit(f"tripinfo dosyası bulunamadı: {a.out}")
    seeds = sorted({s for d in data.values() for s in d})

    if Path(a.baseline).exists():                # sabit ve eşik tabanlı: aynı seed'ler
        for r in csv.DictReader(open(a.baseline, encoding="utf-8")):
            if int(r["seed"]) in seeds and r.get("tripinfo") == "True":
                vals = {k: (float(r[k]) if r[k] not in ("", "None") else None) for k, _ in METRICS}
                data.setdefault((r["control_mode"], r["scenario"]), {})[int(r["seed"])] = vals
    else:
        print(f"(not: {a.baseline} yok; yalnızca MARL sonuçları)", file=sys.stderr)

    controls = [c for c in CONTROLS if any((c, s) in data for s in SCENARIOS)]
    lines = [f"# MARL karşılaştırması (seed {', '.join(map(str, seeds))}; ortalama ± std)", ""]
    for sc in SCENARIOS:
        if not any((c, sc) in data for c in controls):
            continue
        lines += [f"## {sc}", "", "| Metrik | " + " | ".join(LABELS.get(c, c) for c in controls) + " |",
                  "|---|" + "---|" * len(controls)]
        for key, label in METRICS:
            cells = [fmt([v.get(key) for v in data.get((c, sc), {}).values()]) for c in controls]
            lines.append(f"| {label} | " + " | ".join(cells) + " |")
        n = {c: len(data.get((c, sc), {})) for c in controls}
        lines += ["", "Koşu sayısı: " + ", ".join(f"{LABELS.get(c, c)} {n[c]}" for c in controls), ""]
    text = "\n".join(lines)
    print(text)
    if a.md:
        Path(a.md).write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
