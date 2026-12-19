"""
config/scenarios.yaml'daki ayarlara göre her senaryo ve her seed için
SUMO rota dosyası (.rou.xml) ve çalıştırma dosyası (.sumocfg) üretir.

Çıktılar (<dizin> = network.yaml → scenarios_dir, varsayılan sim/scenarios):
          <dizin>/<senaryo>/<senaryo>_seed<N>.rou.xml    (randomTrips ile temel talep)
          <dizin>/<senaryo>/<senaryo>_seed<N>.flows.xml  (varsa ek akışlar: yoğunluk senaryoları)
          <dizin>/<senaryo>/<senaryo>_seed<N>.sumocfg

Bir senaryo "base: normal" derse temel talebi normal senaryonun ayarlarıyla ve aynı seed'le üretilir;
böylece yoğunluk senaryolarının temel trafiği normal senaryoyla birebir aynıdır, fark yalnızca ek akışlardır.

Kullanım (repo kökünden):
  python sim/scenarios/generate_routes.py                 # tüm senaryolar
  python sim/scenarios/generate_routes.py --scenario normal
  python sim/scenarios/generate_routes.py --network-yaml config/grid/network.yaml --scenarios-yaml config/grid/scenarios.yaml

Gereksinim: SUMO kurulu ve SUMO_HOME tanımlı, PyYAML (pip install pyyaml).
"""
import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def rel(target, start):
    """Yolu .sumocfg dosyasına göre göreli ve '/' ayraçlı yazar (Windows ve Linux'ta aynı çalışır)."""
    return os.path.relpath(target, start).replace("\\", "/")


def strip_generated_header(path):
    """randomTrips/duarouter'ın eklediği "generated on <tarih>" yorumlarını siler.
    Bu yorumlar üretim zamanını ve bilgisayara özel tam dosya yollarını içerir; silinmezse
    aynı seed her çalıştırmada farklı dosya üretmiş gibi görünür (git'te sahte değişiklik)."""
    text = path.read_text(encoding="utf-8")
    text = re.sub(r"<!-- generated on .*?-->\s*", "", text, flags=re.DOTALL)
    text = text.replace('<?xml version="1.0" encoding="UTF-8"?>\n',
                        '<?xml version="1.0" encoding="UTF-8"?>\n'
                        "<!-- generate_routes.py ile üretildi; elle düzenlemeyin -->\n", 1)
    path.write_text(text, encoding="utf-8", newline="\n")


def write_flows(path, flows, seed):
    """Ek akışları (yoğunluk) yazar. Varışlar rastgeledir (probability); SUMO'nun seed'i ile tekrarlanabilir."""
    lines = []
    for f in flows:
        prob = f["veh_per_hour"] / 3600.0
        lines.append(
            f'    <flow id="{f["name"]}" from="{f["from_edge"]}" to="{f["to_edge"]}" '
            f'begin="{f["begin_s"]}" end="{f["end_s"]}" probability="{prob:.4f}" '
            f'departLane="best" departSpeed="max"/>  <!-- {f["veh_per_hour"]} araç/sa -->')
    path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<!-- generate_routes.py ile üretildi; elle düzenlemeyin -->\n"
        "<routes>\n" + "\n".join(lines) + "\n</routes>\n",
        encoding="utf-8", newline="\n")


def write_sumocfg(cfg_path, net, routes, additionals, end, seed):
    """routes: rota dosyaları listesi (aynı klasörde)."""
    d = cfg_path.parent
    add = ",".join(rel(a, d) for a in additionals)
    add_line = f'        <additional-files value="{add}"/>\n' if add else ""
    cfg_path.write_text(
        "<!-- generate_routes.py ile üretildi; elle düzenlemeyin -->\n"
        "<configuration>\n"
        "    <input>\n"
        f'        <net-file value="{rel(net, d)}"/>\n'
        f'        <route-files value="{",".join(r.name for r in routes)}"/>\n'
        f"{add_line}"
        "    </input>\n"
        "    <time>\n"
        '        <begin value="0"/>\n'
        f'        <end value="{end}"/>\n'
        "    </time>\n"
        "    <random_number>\n"
        f'        <seed value="{seed}"/>\n'
        "    </random_number>\n"
        "    <report>\n"
        '        <no-step-log value="true"/>\n'
        '        <duration-log.statistics value="true"/>\n'
        "    </report>\n"
        "</configuration>\n",
        encoding="utf-8", newline="\n",
    )


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenario", help="sadece bu senaryoyu üret (varsayılan: hepsi)")
    p.add_argument("--scenarios-yaml", default=str(ROOT / "config/scenarios.yaml"))
    p.add_argument("--network-yaml", default=str(ROOT / "config/network.yaml"))
    a = p.parse_args()

    sumo_home = os.environ.get("SUMO_HOME")
    if not sumo_home:
        sys.exit("SUMO_HOME tanımlı değil.")
    random_trips = Path(sumo_home) / "tools" / "randomTrips.py"

    sc = yaml.safe_load(Path(a.scenarios_yaml).read_text(encoding="utf-8"))
    nw = yaml.safe_load(Path(a.network_yaml).read_text(encoding="utf-8"))

    net = ROOT / nw["net_file"]
    # Henüz oluşturulmamış ek dosyalar (ör. sinyal planları) atlanır
    additionals = [ROOT / f for f in nw.get("additional_files", []) if (ROOT / f).exists()]
    missing = [f for f in nw.get("additional_files", []) if not (ROOT / f).exists()]
    for f in missing:
        print(f"Not: {f} henüz yok, .sumocfg'ye eklenmedi.")

    names = [a.scenario] if a.scenario else list(sc["scenarios"])
    for name in names:
        s = dict(sc["scenarios"][name])
        if "base" in s:  # temel talep başka senaryonun ayarlarıyla (ör. normal)
            s = {**sc["scenarios"][s["base"]], **s}
        out_dir = ROOT / nw.get("scenarios_dir", "sim/scenarios") / name
        out_dir.mkdir(parents=True, exist_ok=True)
        for seed in sc["seeds"]:
            base = out_dir / f"{name}_seed{seed}"
            routes = base.with_suffix(".rou.xml")
            trips = base.with_suffix(".trips.xml")
            cmd = [
                sys.executable, str(random_trips),
                "-n", str(net), "-o", str(trips), "-r", str(routes),
                "--seed", str(seed), "-b", "0", "-e", str(sc["duration_s"]),
                "-p", str(s["period_s"]),
                "--fringe-factor", str(s["fringe_factor"]),
                "--min-distance", str(s["min_distance_m"]),
                "--vehicle-class", "passenger", "--validate", "--remove-loops",
                "--prefix", f"{name}_",
                "--trip-attributes", 'departLane="best" departSpeed="max"',
            ]
            r = subprocess.run(cmd, capture_output=True, text=True)
            if r.returncode != 0:
                print(r.stdout[-2000:], r.stderr[-2000:])
                sys.exit(f"randomTrips başarısız: {name} seed {seed}")
            trips.unlink(missing_ok=True)
            strip_generated_header(routes)
            # randomTrips'in yan ürünü olan .alt.xml dosyası gerekmez
            base.with_suffix(".rou.alt.xml").unlink(missing_ok=True)
            Path(str(routes).replace(".rou.xml", ".rou.alt.xml")).unlink(missing_ok=True)
            route_files = [routes]
            extra = ""
            if s.get("extra_flows"):
                flows = base.with_suffix(".flows.xml")
                write_flows(flows, s["extra_flows"], seed)
                route_files.append(flows)
                extra = " + ek akışlar: " + ", ".join(
                    f'{f["name"]} {f["veh_per_hour"]} araç/sa ({f["begin_s"]}-{f["end_s"]} sn)' for f in s["extra_flows"])
            write_sumocfg(base.with_suffix(".sumocfg"), net, route_files, additionals, sc["duration_s"], seed)
            n = routes.read_text(encoding="utf-8").count("<vehicle ")
            print(f"{name} seed {seed}: {n} araç{extra}")


if __name__ == "__main__":
    main()