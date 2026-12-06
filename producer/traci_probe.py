"""
TraCI deneme betiği (Hafta 1 – çapraz görev).

SUMO'yu TraCI ile başlatır ve belirli aralıklarla her kavşak için
  - trafik ışığının aktif programı ve fazı,
  - E2 dedektörlerinden araç sayısı, duran araç, kuyruk, ortalama hız, doluluk,
  - dedektör üzerindeki araçların ortalama bekleme süresi
değerlerini okuyup ekrana JSON satırı olarak yazar.

Amaç: producer'ın Kafka'ya göndereceği traffic.raw kayıtlarının hangi alanlarla
üretilebileceğini görmek ve docs/contracts.md için örnek veri çıkarmak.
Kafka'ya bir şey göndermez.

Kavşak, ışık ve dedektör ID'leri config/network.yaml'dan okunur (kodda sabit değer yok).

Kullanım (repo kökünden, SUMO kurulu ve SUMO_HOME tanımlı ortamda):
  python3 producer/traci_probe.py --cfg sim/scenarios/normal/normal_seed11.sumocfg
  python3 producer/traci_probe.py --cfg sim/scenarios/normal/normal_seed11.sumocfg --end 600 --interval 30
  python3 producer/traci_probe.py --cfg sim/scenarios/normal/normal_seed11.sumocfg --gui
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]

if "SUMO_HOME" not in os.environ:
    sys.exit("SUMO_HOME tanımlı değil.")
sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402  (SUMO_HOME/tools yola eklendikten sonra)


def detector_ids(j):
    """network.yaml'daki dedektörler: düz ID listesi ya da {id, approach} nesneleri olabilir."""
    return [d["id"] if isinstance(d, dict) else d for d in (j.get("detectors") or [])]


def read_junction(j):
    """Bir kavşağın ışık ve dedektör değerlerini okuyup tek kayıt döndürür."""
    tls = j["tls_id"]
    veh = halting = queue_veh = 0
    speed_sum = occ_sum = 0.0
    waits = []
    dets = detector_ids(j)
    for det in dets:
        n = traci.lanearea.getLastStepVehicleNumber(det)
        veh += n
        halting += traci.lanearea.getLastStepHaltingNumber(det)
        queue_veh += traci.lanearea.getJamLengthVehicle(det)
        speed = traci.lanearea.getLastStepMeanSpeed(det)      # araç yoksa -1 döner
        if n > 0 and speed >= 0:
            speed_sum += speed * n
        occ_sum += traci.lanearea.getLastStepOccupancy(det)  # yüzde
        for vid in traci.lanearea.getLastStepVehicleIDs(det):
            waits.append(traci.vehicle.getWaitingTime(vid))
    n_det = max(len(dets), 1)
    return {
        "junction_id": j["id"],
        "sim_time": traci.simulation.getTime(),
        "t0": int(time.time() * 1000),                         # üretim anı (epoch ms)
        "tl_program": traci.trafficlight.getProgram(tls),
        "tl_phase": traci.trafficlight.getPhase(tls),
        "vehicle_count": veh,
        "halting_count": halting,
        "queue_len_veh": queue_veh,
        "avg_speed_mps": round(speed_sum / veh, 2) if veh else None,
        "occupancy_pct": round(occ_sum / n_det, 2),
        "avg_wait_s": round(sum(waits) / len(waits), 2) if waits else 0.0,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cfg", required=True, help=".sumocfg dosyası")
    p.add_argument("--network-yaml", default=str(ROOT / "config" / "network.yaml"))
    p.add_argument("--interval", type=float, default=30, help="okuma aralığı (simülasyon sn)")
    p.add_argument("--end", type=float, default=300, help="bu simülasyon saniyesinde dur")
    p.add_argument("--gui", action="store_true", help="sumo-gui ile aç")
    a = p.parse_args()

    junctions = yaml.safe_load(Path(a.network_yaml).read_text(encoding="utf-8"))["junctions"]

    binary = "sumo-gui" if a.gui else "sumo"
    traci.start([binary, "-c", a.cfg, "--no-step-log", "true"])
    try:
        next_read = a.interval
        while traci.simulation.getTime() < a.end and traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            if traci.simulation.getTime() >= next_read:
                for j in junctions:
                    print(json.dumps(read_junction(j), ensure_ascii=False))
                next_read += a.interval
    finally:
        traci.close()


if __name__ == "__main__":
    main()