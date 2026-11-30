"""
Trafik ışıklı kavşakların gerçek yaklaşım şeritlerine E2 (laneAreaDetector) dedektörleri üretir.

SUMO'nun hazır aracı (generateTLSE2Detectors.py) dedektörü tek bir şeride sığdırır. OSM'den gelen
ağlarda kavşak öncesi şeritler çok kısa parçalara bölündüğü için dedektörler 0.2 m gibi
kullanışsız uzunluklarda kalıyordu. Bu betik:
  1. Aynı trafik ışığına ait parça kavşaklar arasındaki iç bağlantı şeritlerini atlar,
  2. Gerçek yaklaşım şeridinden geriye doğru (düz giden yolu izleyerek) istenen uzunluğa kadar
     birden çok şeridi birleştirip tek bir çok-şeritli E2 dedektörü oluşturur,
  3. Başka bir sinyalize kavşağa ulaşınca durur (dedektörler kavşaklar arasında karışmaz),
  4. Binek araçların giremediği şeritleri (yaya, servis, bisiklet yolu) atlar.

Sadece Python standart kütüphanesini kullanır (sumolib gerekmez).

Kullanım (repo kökünden):
  python sim/network/make_detectors.py
  python sim/network/make_detectors.py --length 100 --freq 30
"""
import argparse
import re
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path


def read_aliases(network_yaml):
    """config/network.yaml içindeki 'id: J1' / 'tls_id: ...' çiftlerini okur (PyYAML gerektirmez)."""
    aliases = {}
    if not Path(network_yaml).exists():
        return aliases
    current = None
    for line in Path(network_yaml).read_text(encoding="utf-8").splitlines():
        m = re.match(r"\s*-\s*id:\s*([^\s#]+)", line)
        if m:
            current = m.group(1)
            continue
        m = re.match(r"\s*tls_id:\s*([^\s#]+)", line)
        if m and current:
            aliases[m.group(1)] = current
    return aliases


def pick_predecessor(cands, lane, edges, lane_edge, lane_len):
    """Geriye doğru izlenecek önceki şeridi seçer.
    U dönüşleri (t) yok sayılır. Tek aday varsa o; birden çok düz (s) aday varsa
    aynı sokak adını taşıyan, o da yoksa en uzun olan seçilir."""
    cands = [(src, d) for src, d in cands if d != "t"]
    if not cands:
        return None
    if len(cands) == 1:
        return cands[0][0]
    straight = [src for src, d in cands if d == "s"]
    if not straight:
        return None
    if len(straight) == 1:
        return straight[0]
    name = edges[lane_edge[lane]].get("name")
    same = [src for src in straight if name and edges[lane_edge[src]].get("name") == name]
    if len(same) == 1:
        return same[0]
    return max(straight, key=lambda src: lane_len[src])


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--net", default="sim/network/inegol.net.xml")
    p.add_argument("--out", default="sim/network/inegol.det.add.xml")
    p.add_argument("--network-yaml", default="config/network.yaml")
    p.add_argument("--length", type=float, default=100.0, help="hedef dedektör uzunluğu (m)")
    p.add_argument("--freq", type=int, default=30, help="ölçüm aralığı (sn)")
    p.add_argument("--results", default="e2_output.xml", help="SUMO'nun ölçüm yazacağı dosya")
    a = p.parse_args()
    sys.stdout.reconfigure(errors="replace")  # Windows konsolunda Türkçe karakter hatası olmasın

    root = ET.parse(a.net).getroot()

    edges, lane_len, lane_edge, passenger_ok = {}, {}, {}, {}
    for e in root.findall("edge"):
        if e.get("function") == "internal":
            continue
        edges[e.get("id")] = e
        for ln in e.findall("lane"):
            lane_len[ln.get("id")] = float(ln.get("length"))
            allow, disallow = ln.get("allow"), ln.get("disallow")
            passenger_ok[ln.get("id")] = (
                ("passenger" in allow.split()) if allow else not (disallow and "passenger" in disallow.split()))
            lane_edge[ln.get("id")] = e.get("id")

    tls_junctions = {j.get("id") for j in root.findall("junction") if j.get("type") == "traffic_light"}

    preds = defaultdict(list)          # hedef şerit -> [(kaynak şerit, yön)]
    tls_lanes = defaultdict(set)       # tls id -> kontrol ettiği gelen şeritler
    tls_nodes = defaultdict(set)       # tls id -> kontrol ettiği kavşak düğümleri
    for c in root.findall("connection"):
        f, t = c.get("from"), c.get("to")
        if f.startswith(":") or t.startswith(":"):
            continue
        src, dst = f"{f}_{c.get('fromLane')}", f"{t}_{c.get('toLane')}"
        preds[dst].append((src, c.get("dir")))
        if c.get("tl"):
            tls_lanes[c.get("tl")].add(src)
            tls_nodes[c.get("tl")].add(edges[f].get("to"))

    aliases = read_aliases(a.network_yaml)
    lines, summary, skipped = [], defaultdict(list), []

    for tl in sorted(tls_lanes, key=lambda x: aliases.get(x, x)):
        alias = aliases.get(tl, tl)
        n = 0
        for lane in sorted(tls_lanes[tl]):
            edge = edges[lane_edge[lane]]
            # Aynı ışığa ait parça kavşaklar arasındaki iç bağlantı şeridi -> gerçek yaklaşım değil
            if edge.get("from") in tls_nodes[tl]:
                continue
            # Binek araçların giremediği şeritler (yaya/servis/bisiklet yolu) atlanır
            if not passenger_ok.get(lane, True):
                skipped.append((alias, lane, edge.get("name", "") or "-"))
                continue
            path, total = [lane], lane_len[lane]
            while total < a.length:
                prev = pick_predecessor(preds.get(path[0], []), path[0], edges, lane_edge, lane_len)
                if prev is None:
                    break
                prev_edge = edges[lane_edge[prev]]
                # Önceki şerit başka bir sinyalize kavşakta bitiyorsa dur
                if prev_edge.get("to") in tls_junctions or prev in path:
                    break
                path.insert(0, prev)
                total += lane_len[prev]
            # Yol geriye doğru aynı ışığın başka bir parça kavşağından geliyorsa bu bir iç bağlantıdır
            if any(edges[lane_edge[x]].get("from") in tls_nodes[tl] for x in path):
                continue
            first_len = lane_len[path[0]]
            pos = max(0.0, total - a.length) if total > a.length else 0.0
            covered = total - pos
            n += 1
            name = edge.get("name", "") or "-"
            det_id = f"e2_{alias}_{n}"
            lines.append(
                f'    <laneAreaDetector id="{det_id}" lanes="{" ".join(path)}" '
                f'pos="{pos:.2f}" endPos="{lane_len[path[-1]]:.2f}" '
                f'freq="{a.freq}" file="{a.results}" friendlyPos="true"/>'
                f'  <!-- {alias} | {name} | {covered:.0f} m -->'
            )
            summary[alias].append((det_id, name, covered, len(path)))
            assert pos <= first_len

    out = ["<!-- make_detectors.py ile üretildi; elle düzenlemeyin, betiği yeniden çalıştırın -->",
           "<additional>"] + lines + ["</additional>", ""]
    Path(a.out).write_text("\n".join(out), encoding="utf-8")

    print(f"{sum(len(v) for v in summary.values())} dedektör yazıldı -> {a.out}\n")
    for alias, items in summary.items():
        print(f"{alias}:")
        for det_id, name, covered, k in items:
            note = "  <- kısa: yaklaşım yolu kısa veya önceki kavşak çok yakın" if covered < 20 else ""
            print(f"  {det_id:10s} {covered:6.0f} m  ({k} şerit)  {name}{note}")
    for alias, lane, name in skipped:
        print(f"Atlandı ({alias}): {lane} [{name}] - binek araç giremez (yaya/servis yolu)")
    print("\nconfig/network.yaml için:")
    for alias, items in summary.items():
        print(f"  {alias}: detectors: [{', '.join(d for d, *_ in items)}]")


if __name__ == "__main__":
    main()