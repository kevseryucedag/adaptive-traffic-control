"""
Sim runner / producer (docs/contracts.md Bölüm 6).

SUMO'yu TraCI ile çalıştırır ve her simülasyon saniyesinde, her E2 dedektörü için bir
traffic.raw kaydını Kafka'ya gönderir. Simülasyon SIM_SPEED ile gerçek zamanın belirli
bir katı hızında koşar (ör. 5 → 1 simülasyon saniyesi = 0,2 gerçek saniye).

Kapsam: ölçüm yayını (traffic.raw), koşu sonu işareti ve adaptive modda komut uygulama.

Koşu sonu işareti (docs/contracts.md Bölüm 6): Koşu bitince tek bir kayıt gönderilir: run_id boş,
sim_time son saniyenin EOS_JUMP_S ilerisinde. Spark bunu yalnızca watermark'ı ilerletip koşunun son
pencerelerini kapatmak için kullanır, sonra atar. ClickHouse run_id boş kayıtları almaz.

Komut uygulama (docs/contracts.md Bölüm 3, 10, 11): Yalnızca adaptive modda signal.commands dinlenir
(fixed modda komutlar yok sayılır). Bu koşunun komutu kavşağın döngüsü bitince (faz 0'a dönüşte)
setProgram() ile uygulanır ve sonuç signal.applied'a yazılır (t3). Aynı kavşak için bekleyen komut varken
yenisi gelirse eskisi "superseded" olarak raporlanır; koşu biterken uygulanamamış komut "run_ended" olur.

Ayarlar (öncelik sırası: komut satırı > ortam değişkeni > repo kökündeki .env):
  SIM_CONFIG      .sumocfg yolu                     (varsayılan: normal seed 11)
  SIM_SPEED       gerçek zamanın kaç katı; 0 = bekleme yok, mümkün olan en hızlı
  CONTROL_MODE    fixed | adaptive  (run_id'ye yazılır)
  TOPIC_RAW       traffic.raw topic adı
  TOPIC_COMMANDS  signal.commands topic adı (adaptive)
  TOPIC_APPLIED   signal.applied topic adı (adaptive)
  KAFKA_BOOTSTRAP Kafka adresi. Container içinde kafka:9092; bilgisayardan localhost:<KAFKA_HOST_PORT>
  RUN_ID          verilirse aynen kullanılır (deney koşturucu verir); yoksa üretilir
  SIM_OUTPUT_DIR  SUMO trafik çıktılarının klasörü (varsayılan: sim/output). Her koşu için
                  <run_id>_tripinfo.xml ve <run_id>_summary.xml yazılır (contracts.md Bölüm 13).

Kullanım (repo kökünden):
  python producer/sim_runner.py                              # .env ayarlarıyla, Kafka'ya yazar
  python producer/sim_runner.py --speed 0 --end 120          # hızlı deneme: 1-119. saniyeler, beklemesiz
  python producer/sim_runner.py --dry-run --end 5            # Kafka'sız: kayıtları ekrana yazar
"""
import argparse
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import yaml
import traci

ROOT = Path(__file__).resolve().parents[1]
EOS_JUMP_S = 1000  # koşu sonu işaretinin sim_time sıçraması; pencere + watermark süresinden büyük olmalı


# ---------------------------------------------------------------- ayarlar
def load_dotenv(path):
    """Repo kökündeki .env'i okur; ortamda zaten tanımlı olan değişkenlerin üzerine yazmaz."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def parse_args():
    load_dotenv(ROOT / ".env")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cfg", default=os.environ.get("SIM_CONFIG", "sim/scenarios/normal/normal_seed11.sumocfg"))
    p.add_argument("--speed", type=float, default=float(os.environ.get("SIM_SPEED", "5")))
    p.add_argument("--mode", default=os.environ.get("CONTROL_MODE", "fixed"), choices=["fixed", "adaptive"])
    p.add_argument("--bootstrap", default=os.environ.get(
        "KAFKA_BOOTSTRAP", f"localhost:{os.environ.get('KAFKA_HOST_PORT', '29092')}"))
    p.add_argument("--topic", default=os.environ.get("TOPIC_RAW", "traffic.raw"))
    p.add_argument("--commands-topic", default=os.environ.get("TOPIC_COMMANDS", "signal.commands"))
    p.add_argument("--applied-topic", default=os.environ.get("TOPIC_APPLIED", "signal.applied"))
    p.add_argument("--run-id", default=os.environ.get("RUN_ID"))
    p.add_argument("--output-dir", default=os.environ.get("SIM_OUTPUT_DIR", "sim/output"))
    p.add_argument("--network-yaml", default=str(ROOT / "config" / "network.yaml"))
    p.add_argument("--end", type=float,
                   help="bu simülasyon saniyesine gelince dur, o saniye gönderilmez "
                        "(varsayılan: config/scenarios.yaml → duration_s)")
    p.add_argument("--dry-run", action="store_true", help="Kafka'ya yazma, kayıtları ekrana bas")
    p.add_argument("--gui", action="store_true", help="sumo-gui ile aç")
    return p.parse_args()


def make_run_id(cfg, mode):
    """<senaryo>_s<seed>_<kontrol>_<başlangıç> (contracts.md Bölüm 1)."""
    m = re.search(r"([^/\\]+)_seed(\d+)\.sumocfg$", cfg)
    scenario, seed = (m.group(1), m.group(2)) if m else (Path(cfg).stem, "0")
    start = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    return f"{scenario}_s{seed}_{mode}_{start}"


def load_junctions(network_yaml):
    """network.yaml → [(junction_id, tls_id, fixed_program, [(detector_id, approach), ...]), ...]"""
    nw = yaml.safe_load(Path(network_yaml).read_text(encoding="utf-8"))
    out = []
    for j in nw["junctions"]:
        dets = []
        for d in j["detectors"]:
            if not isinstance(d, dict) or d.get("approach") not in ("main", "side"):
                sys.exit(f"network.yaml: {j['id']} dedektörlerinde approach (main/side) eksik. "
                         "Beklenen biçim: - { id: e2_J1_1, approach: side } (contracts.md Bölüm 5)")
            dets.append((d["id"], d["approach"]))
        out.append((j["id"], j["tls_id"], str(j["programs"]["fixed"]), dets))
    return out


# ---------------------------------------------------------------- Kafka
class KafkaSink:
    def __init__(self, bootstrap, topic):
        from confluent_kafka import Producer  # sadece Kafka'ya yazarken gerekir
        self.topic = topic
        self.errors = 0
        self.p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20, "client.id": "sim-runner"})
        md = self.p.list_topics(timeout=10)  # Kafka'ya ulaşılamıyorsa burada hata verir
        if topic not in md.topics:
            sys.exit(f"Kafka'da '{topic}' topic'i yok. docker compose up -d ile kafka-init çalıştı mı?")

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.errors += 1

    def send(self, key, record):
        self.p.produce(self.topic, key=key, value=json.dumps(record, ensure_ascii=False),
                       on_delivery=self._on_delivery)
        self.p.poll(0)

    def close(self):
        self.p.flush(15)


class PrintSink:
    errors = 0

    def send(self, key, record):
        print(json.dumps(record, ensure_ascii=False))

    def close(self):
        pass


class CommandSource:
    """signal.commands okuyucu (yalnızca adaptive). Koşu başından sonra gelen komutları okur."""

    def __init__(self, bootstrap, topic, run_id):
        from confluent_kafka import Consumer, TopicPartition, OFFSET_END
        self.run_id = run_id
        self.c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"sim-runner-{run_id}",
                           "enable.auto.commit": False, "auto.offset.reset": "latest"})
        md = self.c.list_topics(topic, timeout=10)
        if topic not in md.topics or md.topics[topic].error is not None:
            sys.exit(f"Kafka'da '{topic}' topic'i yok. docker compose up -d ile kafka-init çalıştı mı?")
        self.c.assign([TopicPartition(topic, p, OFFSET_END) for p in md.topics[topic].partitions])

    def poll(self):
        """Bu koşuya ait yeni komutlar (liste)."""
        out = []
        for msg in self.c.consume(num_messages=100, timeout=0):
            if msg.error():
                continue
            try:
                cmd = json.loads(msg.value())
            except (ValueError, TypeError):
                continue
            if cmd.get("run_id") == self.run_id:
                out.append(cmd)
        return out

    def close(self):
        self.c.close()


def applied_record(cmd, old_program, applied, error, received_sim_time, sim_time_applied):
    """signal.applied kaydı (contracts.md Bölüm 11)."""
    return {"run_id": cmd["run_id"], "command_id": cmd["command_id"], "junction_id": cmd["junction_id"],
            "old_program_id": old_program, "new_program_id": cmd["new_program_id"],
            "applied": applied, "error": error, "window_end": cmd.get("window_end"),
            "received_sim_time": received_sim_time, "sim_time_applied": sim_time_applied,
            "t0": cmd.get("t0"), "t1": cmd.get("t1"), "t2": cmd.get("t2"), "t3": int(time.time() * 1000)}


# ---------------------------------------------------------------- ölçüm
def mean_or_none(values):
    return round(sum(values) / len(values), 2) if values else None


def read_detector(det_id):
    """Bir E2 dedektörünün o anki değerleri (contracts.md Bölüm 6 alanları)."""
    la = traci.lanearea
    n = la.getLastStepVehicleNumber(det_id)
    speed = la.getLastStepMeanSpeed(det_id)          # araç yoksa -1
    vids = la.getLastStepVehicleIDs(det_id)
    return {
        "vehicle_count": n,
        "halting_veh": la.getLastStepHaltingNumber(det_id),
        "jam_length_m": round(la.getJamLengthMeters(det_id), 2),
        "occupancy_pct": round(la.getLastStepOccupancy(det_id), 2),
        "mean_speed_mps": round(speed, 2) if n > 0 and speed >= 0 else None,
        "wait_s": mean_or_none([traci.vehicle.getWaitingTime(v) for v in vids]),
        "accum_wait_s": mean_or_none([traci.vehicle.getAccumulatedWaitingTime(v) for v in vids]),
    }


# ---------------------------------------------------------------- ana döngü
def main():
    a = parse_args()
    if a.end is None:
        # TraCI ile SUMO .sumocfg'deki bitiş süresinde durmaz, son araç çıkana kadar sürer.
        # Her koşunun aynı sürede bitmesi için (proje dokümanı Bölüm 7) süre senaryo ayarından alınır.
        sc = yaml.safe_load((ROOT / "config" / "scenarios.yaml").read_text(encoding="utf-8"))
        a.end = float(sc["duration_s"])
    run_id = a.run_id or make_run_id(a.cfg, a.mode)
    junctions = load_junctions(a.network_yaml)
    n_det = sum(len(d) for *_, d in junctions)
    sink = PrintSink() if a.dry_run else KafkaSink(a.bootstrap, a.topic)
    adaptive = a.mode == "adaptive" and not a.dry_run
    commands = CommandSource(a.bootstrap, a.commands_topic, run_id) if adaptive else None
    applied_sink = KafkaSink(a.bootstrap, a.applied_topic) if adaptive else None
    tls_of = {jid: tls for jid, tls, _, _ in junctions}
    pending = {}      # junction_id -> (komut, alındığı sim_time)
    last_phase = {}   # junction_id -> önceki adımdaki faz

    print(f"run_id={run_id}  cfg={a.cfg}  speed={str(a.speed) + 'x' if a.speed else 'beklemesiz'}  mode={a.mode}  "
          f"dedektör={n_det}  hedef={'ekran' if a.dry_run else a.bootstrap + '/' + a.topic}", file=sys.stderr)

    # Trafik metrikleri (bekleme, seyahat süresi, duruş, hız, throughput) için yolculuk sonu çıktıları.
    # Koşu bitiminde yolda kalan (write-unfinished) ve kuyruk yüzünden hâlâ ağa giremeyen (write-undeparted) araçlar da
    # yazılır; yoksa en çok bekleyenler sonuçtan düşer.
    out_dir = Path(a.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    traci.start(["sumo-gui" if a.gui else "sumo", "-c", a.cfg, "--no-step-log", "true",
                 "--tripinfo-output", str(out_dir / f"{run_id}_tripinfo.xml"),
                 "--tripinfo-output.write-unfinished", "true",
                 "--tripinfo-output.write-undeparted", "true",
                 "--summary-output", str(out_dir / f"{run_id}_summary.xml")])
    seq = 0
    sim_time = 0.0
    try:
        # Başlangıçta sabit zamanlı program açıkça seçilir (yükleme sırasına güvenilmez)
        for _, tls, fixed, _ in junctions:
            traci.trafficlight.setProgram(tls, fixed)

        wall_start = time.time()
        next_report = 300.0
        while traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            sim_time = traci.simulation.getTime()
            if sim_time >= a.end:  # bitiş saniyesi gönderilmez: son pencere tam 30 sn olur
                break

            if adaptive:
                for cmd in commands.poll():
                    jid = cmd.get("junction_id")
                    if jid not in tls_of:
                        continue
                    if jid in pending:   # bekleyen komut varken yenisi geldi: eskisi iptal
                        old_cmd, old_recv = pending[jid]
                        applied_sink.send(jid, applied_record(old_cmd, traci.trafficlight.getProgram(tls_of[jid]),
                                                              False, "superseded", old_recv, None))
                    pending[jid] = (cmd, sim_time)

            for jid, tls, _, dets in junctions:
                phase = traci.trafficlight.getPhase(tls)
                # Döngü sonu (faz 0'a dönüş): bekleyen komut güvenle uygulanır
                if adaptive and jid in pending and phase == 0 and last_phase.get(jid, 0) != 0:
                    cmd, recv = pending.pop(jid)
                    old_program = traci.trafficlight.getProgram(tls)
                    try:
                        traci.trafficlight.setProgram(tls, cmd["new_program_id"])
                        traci.trafficlight.setPhase(tls, 0)   # yeni programın döngüsü baştan başlar
                        rec = applied_record(cmd, old_program, True, None, recv, sim_time)
                    except traci.TraCIException as e:
                        rec = applied_record(cmd, old_program, False, str(e), recv, None)
                    applied_sink.send(jid, rec)
                    print(f"sim={sim_time:.0f}s  {jid}: {old_program} -> {cmd['new_program_id']} "
                          f"({cmd.get('reason')}, uygulandı={rec['applied']})", file=sys.stderr)
                last_phase[jid] = phase
                program = traci.trafficlight.getProgram(tls)
                for det_id, approach in dets:
                    seq += 1
                    rec = {"run_id": run_id, "seq": seq, "junction_id": jid, "detector_id": det_id,
                           "approach": approach, "sim_time": sim_time, "t0": int(time.time() * 1000),
                           "active_program": program, "tl_phase": phase}
                    rec.update(read_detector(det_id))
                    sink.send(jid, rec)

            # Hız ayarı: sim_time saniyesi, gerçek zamanda sim_time / speed saniyeye denk gelmeli
            if a.speed > 0:
                wait = wall_start + sim_time / a.speed - time.time()
                if wait > 0:
                    time.sleep(wait)

            if sim_time >= next_report:
                elapsed = time.time() - wall_start
                lag = elapsed - (sim_time / a.speed if a.speed > 0 else elapsed)
                print(f"sim={sim_time:.0f}s  kayıt={seq}  {seq / elapsed:.0f} kayıt/sn  "
                      f"gecikme={lag:.1f}s  hata={sink.errors}", file=sys.stderr)
                next_report += 300
    except KeyboardInterrupt:
        print("Durduruldu.", file=sys.stderr)
    finally:
        if adaptive:
            for jid, (cmd, recv) in pending.items():   # koşu bitti, uygulanamayan komutlar
                applied_sink.send(jid, applied_record(cmd, cmd.get("old_program_id"), False, "run_ended", recv, None))
            applied_sink.close()
            commands.close()
        traci.close()
        # Koşu sonu işareti: Spark'ın son pencereleri kapatabilmesi için watermark'ı ileri iter
        sink.send("__eos__", {"run_id": "", "junction_id": "__eos__", "detector_id": "__eos__",
                              "sim_time": sim_time + EOS_JUMP_S, "t0": int(time.time() * 1000),
                              "end_of_run": run_id})
        sink.close()
        print(f"Bitti: run_id={run_id}  toplam kayıt={seq}  gönderim hatası={sink.errors}", file=sys.stderr)


if __name__ == "__main__":
    main()