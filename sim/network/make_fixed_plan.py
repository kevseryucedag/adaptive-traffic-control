"""
Sabit zamanlı (baseline) sinyal planını Webster yöntemiyle üretir.

SUMO'nun tlsCycleAdaptation.py aracını, config/network.yaml'daki generation.fixed_plan ayarlarıyla
çalıştırır. Plan, belirtilen senaryonun (varsayılan: normal, seed 11) trafiğine göre hesaplanır.
Çıktı: network.yaml additional_files içindeki .tls.add.xml dosyası.

Ağ veya normal senaryo değişirse bu betik yeniden çalıştırılır; aynı girdilerle her bilgisayarda
aynı dosyayı üretir (proje dokümanı Bölüm 9, yeniden çalıştırılabilirlik).

Kullanım (repo kökünden):
  python sim/network/make_fixed_plan.py
  python sim/network/make_fixed_plan.py --network-yaml config/grid/network.yaml   # başka bir ağ

Gereksinim: SUMO kurulu ve SUMO_HOME tanımlı, PyYAML.
"""
import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--network-yaml", default=str(ROOT / "config" / "network.yaml"))
    a = p.parse_args()
    sumo_home = os.environ.get("SUMO_HOME")
    if not sumo_home:
        sys.exit("SUMO_HOME tanımlı değil.")

    nw = yaml.safe_load(Path(a.network_yaml).read_text(encoding="utf-8"))
    fp = nw["generation"]["fixed_plan"]
    tls_files = [f for f in nw.get("additional_files", []) if f.endswith(".tls.add.xml")]
    if len(tls_files) != 1:
        sys.exit("network.yaml additional_files içinde tam olarak bir .tls.add.xml dosyası olmalı.")

    net = ROOT / nw["net_file"]
    out = ROOT / tls_files[0]
    sc = fp["demand_scenario"]
    routes = ROOT / nw.get("scenarios_dir", "sim/scenarios") / sc / f"{sc}_seed{fp['demand_seed']}.rou.xml"
    if not routes.exists():
        sys.exit(f"{routes.relative_to(ROOT)} yok. Önce: python sim/scenarios/generate_routes.py")

    cmd = [
        sys.executable, str(Path(sumo_home) / "tools" / "tlsCycleAdaptation.py"),
        "-n", str(net), "-r", str(routes), "-o", str(out),
        "-p", str(fp["program_id"]),
        "-g", str(fp["min_green_s"]),
        "--min-cycle", str(fp["min_cycle_s"]),
        "--max-cycle", str(fp["max_cycle_s"]),
    ]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout[-2000:], r.stderr[-2000:])
        sys.exit("tlsCycleAdaptation başarısız.")

    # Üretim tarihi ve bilgisayara özel yolları içeren başlık yorumu silinir (her yerde aynı dosya)
    text = out.read_text(encoding="utf-8")
    text = re.sub(r"<!-- generated on .*?-->\s*", "", text, flags=re.DOTALL)
    text = text.replace('<?xml version="1.0" encoding="UTF-8"?>\n',
                        '<?xml version="1.0" encoding="UTF-8"?>\n'
                        "<!-- make_fixed_plan.py ile üretildi (Webster); elle düzenlemeyin -->\n", 1)
    out.write_text(text, encoding="utf-8", newline="\n")

    # Özet: kavşak başına döngü ve yeşil süreleri
    aliases = {j["tls_id"]: j["id"] for j in nw["junctions"]}
    for m in re.finditer(r'<tlLogic id="([^"]+)".*?</tlLogic>', text, flags=re.DOTALL):
        durs = [int(float(d)) for d in re.findall(r'<phase duration="([\d.]+)"', m.group(0))]
        print(f"{aliases.get(m.group(1), m.group(1))}: döngü {sum(durs)} sn, fazlar {durs}")
    print(f"-> {out.relative_to(ROOT).as_posix()}")


if __name__ == "__main__":
    main()