"""
Alternatif sinyal planlarını (main-long-green, side-priority) sabit zamanlı plandan türetir.

Yöntem: Sabit planın (fixed, Webster) her yeşil fazı, o fazda yeşil yanan bağlantıların hangi
yaklaşımdan geldiğine göre sınıflanır:
  main  : ağırlıklı olarak ana aks (approach: main) dedektörlü şeritlere yeşil verir
  side  : ağırlıklı olarak yan yol (approach: side) şeritlerine yeşil verir
  nötr  : ölçülen şeritlere yeşil vermez (ör. servis yolu, kavşak içi bağlantı)
Bütün yeşil fazlarda sürekli yeşil kalan bağlantılar sınıflamada sayılmaz.
Sonra fazların yeşil süreleri network.yaml → generation.alt_plans çarpanlarıyla uzatılır;
sarı süreleri ve faz sırası değişmez. Döngü max_cycle_s'yi aşarsa uzatma orantılı küçültülür.

Her kavşak için yalnızca network.yaml → programs.alternatives'te yazan planlar üretilir.
Çıktı: network.yaml additional_files içindeki .alt.add.xml dosyası.

Kullanım (repo kökünden):
  python sim/network/make_alt_plans.py            # planları üret
  python sim/network/make_alt_plans.py --check    # her planı normal senaryoda dene (SUMO gerekir)
  python sim/network/make_alt_plans.py --check --cfg sim/scenarios/main-surge/main-surge_seed11.sumocfg
  python sim/network/make_alt_plans.py --network-yaml config/grid/network.yaml   # başka bir ağ
"""
import argparse
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def one_file(nw, suffix):
    files = [f for f in nw.get("additional_files", []) if f.endswith(suffix)]
    if len(files) != 1:
        sys.exit(f"network.yaml additional_files içinde tam olarak bir {suffix} dosyası olmalı.")
    return ROOT / files[0]


def link_approaches(net_root, tls_id, lane_approach):
    """tls'in bağlantı indeksi → main / side / None (ölçülmeyen şerit)."""
    out = {}
    for c in net_root.findall("connection"):
        if c.get("tl") == tls_id:
            lane = f"{c.get('from')}_{c.get('fromLane')}"
            out[int(c.get("linkIndex"))] = lane_approach.get(lane)
    return out


def classify(phases, links):
    """Her faz için 'main' / 'side' / 'neutral' / 'yellow'."""
    is_yellow = [("y" in p["state"].lower()) for p in phases]
    greens = [p for p, y in zip(phases, is_yellow) if not y]
    always = {i for i in links if all(g["state"][i] in "Gg" for g in greens)}
    kinds = []
    for p, y in zip(phases, is_yellow):
        if y:
            kinds.append("yellow")
            continue
        lit = [i for i, ch in enumerate(p["state"]) if ch in "Gg" and i not in always]
        m = sum(1 for i in lit if links.get(i) == "main")
        s = sum(1 for i in lit if links.get(i) == "side")
        kinds.append("main" if m > s else "side" if s > m else "neutral")
    return kinds


def stretch(phases, kinds, factors, max_cycle):
    """Yeşil süreleri çarpanlarla uzatır; döngü sınırını aşarsa ek süreyi orantılı küçültür."""
    base = [p["duration"] for p in phases]
    extra = [round(d * (factors.get(k, 1.0) - 1.0)) if k in ("main", "side") else 0
             for d, k in zip(base, kinds)]
    room = max_cycle - sum(base)
    if sum(extra) > room > 0:
        extra = [int(e * room / sum(extra)) for e in extra]
    elif room <= 0:
        extra = [0] * len(extra)
    return [d + e for d, e in zip(base, extra)]


def generate(nw):
    gen = nw["generation"]["alt_plans"]
    net_root = ET.parse(ROOT / nw["net_file"]).getroot()
    det_root = ET.parse(one_file(nw, ".det.add.xml")).getroot()
    fixed_root = ET.parse(one_file(nw, ".tls.add.xml")).getroot()
    out_path = one_file(nw, ".alt.add.xml")

    det_last_lane = {d.get("id"): d.get("lanes").split()[-1] for d in det_root.iter("laneAreaDetector")}
    lines, summary = [], []
    for j in nw["junctions"]:
        tls = j["tls_id"]
        lane_approach = {det_last_lane[d["id"]]: d["approach"] for d in j["detectors"]}
        links = link_approaches(net_root, tls, lane_approach)
        fixed = next(t for t in fixed_root.iter("tlLogic")
                     if t.get("id") == tls and t.get("programID") == str(j["programs"]["fixed"]))
        phases = [{"duration": int(float(p.get("duration"))), "state": p.get("state")}
                  for p in fixed.findall("phase")]
        kinds = classify(phases, links)
        for plan in j["programs"].get("alternatives") or []:
            durs = stretch(phases, kinds, gen[plan], gen["max_cycle_s"])
            lines.append(f'    <tlLogic id="{tls}" type="static" programID="{plan}" offset="0">'
                         f'  <!-- {j["id"]} -->')
            for p, d, k in zip(phases, durs, kinds):
                lines.append(f'        <phase duration="{d}" state="{p["state"]}"/>  <!-- {k} -->')
            lines.append("    </tlLogic>")
            summary.append((j["id"], plan, [p["duration"] for p in phases], durs, kinds))

    out_path.write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<!-- make_alt_plans.py ile üretildi; elle düzenlemeyin -->\n"
        "<additional>\n" + "\n".join(lines) + "\n</additional>\n",
        encoding="utf-8", newline="\n")

    for jid, plan, base, durs, kinds in summary:
        tag = "".join({"main": "M", "side": "S", "neutral": "n", "yellow": "."}[k] for k in kinds)
        print(f"{jid} {plan:16s} döngü {sum(base)} -> {sum(durs)} sn  fazlar {durs}  [{tag}]")
    print(f"-> {out_path.relative_to(ROOT).as_posix()}")
    return summary


def check(nw, cfg=None):
    """Her planı tüm koşu boyunca sabit tutup bir senaryoda dener (sağlama testi)."""
    import traci
    sc = nw["generation"]["fixed_plan"]
    cfg = (ROOT / cfg) if cfg else \
        ROOT / nw.get("scenarios_dir", "sim/scenarios") / sc["demand_scenario"] / f"{sc['demand_scenario']}_seed{sc['demand_seed']}.sumocfg"
    plans = ["fixed", "main-long-green", "side-priority"]
    print(f"\nSağlama testi: {cfg.relative_to(ROOT).as_posix()} (plan tüm koşu boyunca sabit)")
    for plan in plans:
        with tempfile.TemporaryDirectory() as tmp:
            trip = os.path.join(tmp, "trip.xml")
            traci.start(["sumo", "-c", str(cfg), "--tripinfo-output", trip, "--no-step-log", "true",
                         "--duration-log.statistics", "false"], stdout=subprocess.DEVNULL)
            for j in nw["junctions"]:
                p = plan if plan == "fixed" or plan in (j["programs"].get("alternatives") or []) \
                    else str(j["programs"]["fixed"])
                traci.trafficlight.setProgram(j["tls_id"], p if p != "fixed" else str(j["programs"]["fixed"]))
            teleports = 0
            while traci.simulation.getMinExpectedNumber() > 0:
                traci.simulationStep()
                teleports += traci.simulation.getStartingTeleportNumber()
            traci.close()
            trips = list(ET.parse(trip).getroot().iter("tripinfo"))
            waits = [float(t.get("waitingTime")) for t in trips]
            # Toplam gecikme = yolda kaybedilen süre + ağa giremeden girişte bekleme.
            # Kuyruk giriş noktasına taşınca gecikme departDelay'e yazılır; sadece waitingTime buna kör kalır.
            delays = [float(t.get("timeLoss")) + float(t.get("departDelay")) for t in trips]
        print(f"  {plan:16s} araç {len(trips):4d}  ort. bekleme {sum(waits) / len(trips):6.1f} sn  "
              f"ort. toplam gecikme {sum(delays) / len(trips):6.1f} sn  teleport {teleports}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--check", action="store_true", help="planları bir senaryoda dene")
    p.add_argument("--cfg", help="--check için .sumocfg (varsayılan: normal senaryo)")
    p.add_argument("--network-yaml", default=str(ROOT / "config" / "network.yaml"))
    a = p.parse_args()
    sys.stdout.reconfigure(errors="replace")  # Windows konsolunda/borusunda karakter hatası olmasın
    nw = yaml.safe_load(Path(a.network_yaml).read_text(encoding="utf-8"))
    generate(nw)
    if a.check:
        check(nw, a.cfg)


if __name__ == "__main__":
    main()