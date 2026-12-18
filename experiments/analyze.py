"""Deney sonuçlarının analizi: koşu başına metrikler, sabit / adaptif karşılaştırması, tablolar ve grafikler.

Proje dokümanı Bölüm 8 ve görev planı §4:
  Trafik metrikleri  SUMO tripinfo (sim/output/<run_id>_tripinfo.xml, experiments/tripinfo.py) +
                     kuyruk (ClickHouse metrics)
  Sistem metrikleri  uçtan uca gecikme t3 − t0 (latency), Spark gecikmesi t1 − t0 (window_continuity),
                     işlenen kayıt/sn (spark_progress), süreklilik (raw_continuity, window_continuity)
  Karşılaştırma      seed ortalaması ± std; iyileşme % = (sabit − adaptif) / sabit × 100
                     (yüksek-iyi metriklerde (adaptif − sabit) / sabit × 100); pozitif = adaptif daha iyi

Koşular runs tablosundan alınır (status = finished). Yalnızca süresi --end olan koşular kullanılır;
aynı senaryo / seed / kontrol türü için birden çok koşu varsa en yenisi alınır.

Çıktılar (experiments/results/):
  run_metrics.csv     koşu başına tüm metrikler
  summary.csv / .md   senaryo × metrik: sabit, adaptif (ort ± std, n), iyileşme %
  system.md           sistem metrikleri (kontrol türüne göre)
  figures/*.png       çubuk grafikler, kuyruk – zaman (plan değişimleri işaretli), gecikme dağılımı

Kullanım (repo kökünden):
  python experiments/analyze.py                 # 3600 sn'lik koşular
  python experiments/analyze.py --end 2700      # 2700 sn'lik deneme koşuları
"""
import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_matrix import ROOT, ClickHouse, load_env, q  # noqa: E402
from tripinfo import summarize  # noqa: E402

RESULTS = ROOT / "experiments" / "results"
FIGURES = RESULTS / "figures"
SIM_OUTPUT = ROOT / "sim" / "output"

# (anahtar, tablo etiketi, birim, yüksek-iyi mi)
TRAFFIC = [
    ("avg_waiting_s", "Ortalama bekleme", "sn", False),
    ("avg_queue_veh", "Ortalama kuyruk", "araç", False),
    ("avg_travel_time_s", "Ortalama seyahat süresi", "sn", False),
    ("throughput_veh_h", "Throughput", "araç/sa", True),
    ("avg_speed_mps", "Ortalama hız", "m/s", True),
    ("avg_stops", "Ortalama duruş sayısı", "", False),
    ("avg_time_loss_s", "Ortalama zaman kaybı", "sn", False),
    ("avg_depart_delay_s", "Ortalama ağa giriş gecikmesi", "sn", False),
    ("avg_total_delay_s", "Ortalama toplam gecikme (zaman kaybı + giriş gecikmesi)", "sn", False),
]
SYSTEM = [
    ("e2e_avg_ms", "Uçtan uca gecikme t3 − t0, ortalama", "ms"),
    ("e2e_p95_ms", "Uçtan uca gecikme t3 − t0, p95", "ms"),
    ("spark_avg_ms", "Spark gecikmesi t1 − t0, ortalama", "ms"),
    ("spark_p95_ms", "Spark gecikmesi t1 − t0, p95", "ms"),
    ("records_per_s", "İşlenen kayıt/sn (Spark)", "kayıt/sn"),
    ("missing_seq_pct", "Kayıp mesaj oranı", "%"),
    ("incomplete_window_pct", "Eksik pencere oranı", "%"),
    ("decisions", "Plan değişikliği sayısı", "adet"),
]
MODES = ("fixed", "adaptive")
MODE_TR = {"fixed": "Sabit", "adaptive": "Adaptif"}


def rows(ch, sql):
    out = ch.run(sql + " FORMAT JSONEachRow")
    return [json.loads(line) for line in out.splitlines() if line.strip()]


def by_run(ch, sql):
    return {r.pop("run_id"): r for r in rows(ch, sql)}


# ---------------------------------------------------------------- 1. koşu başına metrikler
def load_runs(ch, end_s):
    """Bitmiş ve süresi end_s olan koşular; senaryo/seed/kontrol başına en yenisi."""
    runs = rows(ch, "SELECT run_id, scenario, seed, control_mode, started_at FROM runs FINAL "
                    "WHERE status = 'finished' ORDER BY started_at")
    last_sim = by_run(ch, "SELECT run_id, max(sim_time) AS last_sim FROM raw_measurements GROUP BY run_id")
    latest = {}
    for r in runs:
        ls = last_sim.get(r["run_id"], {}).get("last_sim")
        if ls is None or abs(float(ls) - (end_s - 1)) > 1:      # sim_time 1 … end_s − 1
            continue
        latest[(r["scenario"], int(r["seed"]), r["control_mode"])] = r
    return sorted(latest.values(), key=lambda r: (r["scenario"], int(r["seed"]), r["control_mode"]))


def run_metrics(ch, runs, end_s):
    ids = ", ".join(q(r["run_id"]) for r in runs) or "''"
    queue = by_run(ch, f"SELECT run_id, avg(avg_queue_veh) AS avg_queue_veh, max(max_queue_veh) AS max_queue_veh "
                       f"FROM metrics WHERE run_id IN ({ids}) GROUP BY run_id")
    e2e = by_run(ch, f"SELECT run_id, avg(e2e_ms) AS e2e_avg_ms, quantile(0.95)(e2e_ms) AS e2e_p95_ms "
                     f"FROM latency WHERE run_id IN ({ids}) AND applied GROUP BY run_id")
    spark = by_run(ch, f"SELECT run_id, avg(spark_ms) AS spark_avg_ms, quantile(0.95)(spark_ms) AS spark_p95_ms, "
                       f"100 * countIf(incomplete) / count() AS incomplete_window_pct "
                       f"FROM window_continuity WHERE run_id IN ({ids}) GROUP BY run_id")
    raw = by_run(ch, f"SELECT run_id, missing_pct AS missing_seq_pct FROM raw_continuity WHERE run_id IN ({ids})")
    rps = by_run(ch, f"SELECT run_id, avg(processed_rows_per_s) AS records_per_s FROM spark_progress "
                     f"WHERE run_id IN ({ids}) AND num_input_rows > 0 GROUP BY run_id")
    dec = by_run(ch, f"SELECT run_id, count() AS decisions FROM decisions WHERE run_id IN ({ids}) GROUP BY run_id")

    out = []
    for r in runs:
        rid = r["run_id"]
        ti = SIM_OUTPUT / f"{rid}_tripinfo.xml"
        m = {"run_id": rid, "scenario": r["scenario"], "seed": int(r["seed"]), "control_mode": r["control_mode"],
             "tripinfo": ti.exists()}
        if ti.exists():
            m.update(summarize(ti, end_s))
        for src in (queue, e2e, spark, raw, rps, dec):
            m.update(src.get(rid, {}))
        m.setdefault("decisions", 0)
        out.append({k: (round(float(v), 3) if isinstance(v, (int, float)) and not isinstance(v, bool)
                        and k != "seed" else v) for k, v in m.items()})
    return out


# ---------------------------------------------------------------- 2. karşılaştırma
def mean_std(values):
    vals = [float(v) for v in values if v is not None]
    if not vals:
        return None, None, 0
    return statistics.mean(vals), (statistics.stdev(vals) if len(vals) > 1 else 0.0), len(vals)


def improvement(fixed, adaptive, higher_better):
    if fixed in (None, 0) or adaptive is None:
        return None
    return (adaptive - fixed) / fixed * 100 if higher_better else (fixed - adaptive) / fixed * 100


def compare(metrics):
    groups = defaultdict(list)
    for m in metrics:
        groups[(m["scenario"], m["control_mode"])].append(m)
    table = []
    for sc in sorted({m["scenario"] for m in metrics}):
        for key, label, unit, hb in TRAFFIC:
            f = mean_std(m.get(key) for m in groups[(sc, "fixed")])
            a = mean_std(m.get(key) for m in groups[(sc, "adaptive")])
            table.append({"scenario": sc, "metric": key, "label": label, "unit": unit,
                          "fixed_mean": f[0], "fixed_std": f[1], "fixed_n": f[2],
                          "adaptive_mean": a[0], "adaptive_std": a[1], "adaptive_n": a[2],
                          "improvement_pct": improvement(f[0], a[0], hb)})
    return table, groups


def fmt(mean, std, nd=2):
    return "—" if mean is None else f"{mean:.{nd}f} ± {std:.{nd}f}"


def write_tables(metrics, table, groups):
    RESULTS.mkdir(parents=True, exist_ok=True)
    keys = list(dict.fromkeys(k for m in metrics for k in m))
    with (RESULTS / "run_metrics.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(metrics)
    with (RESULTS / "summary.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(table[0]) if table else ["scenario"])
        w.writeheader()
        w.writerows(table)

    md = ["# Trafik metrikleri: sabit / adaptif (seed ortalaması ± std)", "",
          "İyileşme % = (sabit − adaptif) / sabit × 100; throughput ve hızda (adaptif − sabit) / sabit × 100. "
          "Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir.", ""]
    for sc in sorted({t["scenario"] for t in table}):
        rows_ = [t for t in table if t["scenario"] == sc]
        n = f"koşu: sabit {len(groups[(sc, 'fixed')])}, adaptif {len(groups[(sc, 'adaptive')])}"
        md += [f"## {sc} ({n})", "", "| Metrik | Sabit | Adaptif | İyileşme % |", "|---|---|---|---|"]
        for t in rows_:
            imp = "—" if t["improvement_pct"] is None else f"{t['improvement_pct']:+.1f}"
            label = f"{t['label']} ({t['unit']})" if t["unit"] else t["label"]
            md.append(f"| {label} | {fmt(t['fixed_mean'], t['fixed_std'])} | "
                      f"{fmt(t['adaptive_mean'], t['adaptive_std'])} | {imp} |")
        md.append("")
    (RESULTS / "summary.md").write_text("\n".join(md), encoding="utf-8")

    sys_md = ["# Sistem metrikleri (koşu ortalaması ± std)", "", "| Metrik | Sabit | Adaptif |", "|---|---|---|"]
    for key, label, unit in SYSTEM:
        cells = []
        for mode in MODES:
            vals = [m.get(key) for g, ms in groups.items() if g[1] == mode for m in ms]
            mu, sd, _ = mean_std(vals)
            cells.append(fmt(mu, sd, 1))
        sys_md.append(f"| {label} ({unit}) | {cells[0]} | {cells[1]} |")
    (RESULTS / "system.md").write_text("\n".join(sys_md) + "\n", encoding="utf-8")


# ---------------------------------------------------------------- 3. grafikler
def figures(ch, metrics, table):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    FIGURES.mkdir(parents=True, exist_ok=True)
    scenarios = sorted({t["scenario"] for t in table})
    colors = {"fixed": "#8c8c8c", "adaptive": "#2f6fb0"}

    # Şekil 2: senaryo bazında çubuk grafikler
    keys = TRAFFIC[:6]  # 2×3 çubuk grafik; zaman kaybı ve gecikme metrikleri yalnızca tabloda
    fig, axes = plt.subplots(2, 3, figsize=(13, 7))
    for ax, (key, label, unit, _) in zip(axes.flat, keys):
        for i, mode in enumerate(MODES):
            ts = [next((t for t in table if t["scenario"] == sc and t["metric"] == key), None) for sc in scenarios]
            means = [t[f"{mode}_mean"] or 0 for t in ts]
            stds = [t[f"{mode}_std"] or 0 for t in ts]
            xs = [x + (i - 0.5) * 0.38 for x in range(len(scenarios))]
            ax.bar(xs, means, 0.38, yerr=stds, capsize=3, color=colors[mode], label=MODE_TR[mode])
        ax.set_xticks(range(len(scenarios)), scenarios)
        ax.set_title(f"{label} ({unit})" if unit else label, fontsize=10)
        ax.grid(axis="y", alpha=0.3)
    axes.flat[0].legend()
    fig.suptitle("Sabit ve adaptif kontrol (seed ortalaması ± std)")
    fig.tight_layout()
    fig.savefig(FIGURES / "bar_traffic.png", dpi=150)
    plt.close(fig)

    # Şekil 3: kuyruk – zaman, plan değişimleri işaretli (her senaryoda en çok karar alan kavşak, ilk seed)
    for sc in scenarios:
        pair = {m["control_mode"]: m for m in metrics if m["scenario"] == sc
                and m["seed"] == min(x["seed"] for x in metrics if x["scenario"] == sc)}
        if "adaptive" not in pair:
            continue
        aid = pair["adaptive"]["run_id"]
        top = rows(ch, f"SELECT junction_id, count() AS n FROM decisions WHERE run_id = {q(aid)} "
                       f"GROUP BY junction_id ORDER BY n DESC LIMIT 1")
        jid = top[0]["junction_id"] if top else "J3"
        fig, ax = plt.subplots(figsize=(11, 4))
        for mode, m in pair.items():
            pts = rows(ch, f"SELECT window_end, avg_queue_veh FROM metrics WHERE run_id = {q(m['run_id'])} "
                           f"AND junction_id = {q(jid)} ORDER BY window_end")
            ax.plot([p["window_end"] for p in pts], [p["avg_queue_veh"] for p in pts],
                    color=colors[mode], label=MODE_TR[mode], lw=1.6)
        changes = rows(ch, f"SELECT sim_time_applied, new_program_id FROM applied WHERE run_id = {q(aid)} "
                           f"AND junction_id = {q(jid)} AND applied ORDER BY sim_time_applied")
        for c in changes:
            ax.axvline(c["sim_time_applied"], color="#d9822b", ls="--", lw=1)
            ax.annotate(c["new_program_id"], (c["sim_time_applied"], ax.get_ylim()[1]), rotation=90,
                        fontsize=7, va="top", ha="right", color="#d9822b")
        ax.set_xlabel("Simülasyon zamanı (sn)")
        ax.set_ylabel("Ortalama kuyruk (araç)")
        ax.set_title(f"{sc} – {jid}: kuyruk ve plan değişimleri (seed {pair['adaptive']['seed']})")
        ax.grid(alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(FIGURES / f"queue_{sc}.png", dpi=150)
        plt.close(fig)

    # Şekil 4: gecikme dağılımı (adaptif koşular)
    ids = ", ".join(q(m["run_id"]) for m in metrics if m["control_mode"] == "adaptive") or "''"
    e2e = [r["e2e_ms"] / 1000 for r in rows(ch, f"SELECT e2e_ms FROM latency WHERE run_id IN ({ids}) AND applied")]
    spark = [r["spark_ms"] / 1000 for r in rows(ch, f"SELECT spark_ms FROM window_continuity WHERE run_id IN ({ids})")]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    for ax, data, title in ((axes[0], spark, "Spark gecikmesi t1 − t0 (pencere başına)"),
                            (axes[1], e2e, "Uçtan uca gecikme t3 − t0 (karar başına)")):
        if data:
            ax.hist(data, bins=min(30, max(5, len(data) // 2)), color="#2f6fb0", alpha=0.85)
            ax.axvline(statistics.median(data), color="k", ls="--", lw=1, label=f"medyan {statistics.median(data):.2f} sn")
            ax.legend()
        ax.set_title(title, fontsize=10)
        ax.set_xlabel("sn")
        ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(FIGURES / "latency_dist.png", dpi=150)
    plt.close(fig)


# ---------------------------------------------------------------- ana akış
def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--end", type=float, default=3600, help="yalnızca bu süredeki koşular (varsayılan 3600)")
    p.add_argument("--no-figures", action="store_true", help="grafik üretme")
    a = p.parse_args()

    ch = ClickHouse(load_env())
    runs = load_runs(ch, a.end)
    print(f"{len(runs)} koşu (süre {a.end:g} sn):")
    for r in runs:
        print(f"  {r['run_id']}")
    if not runs:
        return
    metrics = run_metrics(ch, runs, a.end)
    missing = [m["run_id"] for m in metrics if not m["tripinfo"]]
    if missing:
        print(f"! tripinfo dosyası yok ({len(missing)} koşu), trafik metrikleri boş: {', '.join(missing)}")
    table, groups = compare(metrics)
    write_tables(metrics, table, groups)
    if not a.no_figures:
        figures(ch, metrics, table)
    print((RESULTS / "summary.md").read_text(encoding="utf-8"))
    print(f"Çıktılar: {RESULTS.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
