"""Deney koşturucu: senaryo × kontrol türü × seed matrisini tek komutla çalıştırır.

Her koşu için (docs/contracts.md Bölüm 2, koşu izolasyonu):
  1. Spark işi koşuya özel RUN_ID ile yeniden oluşturulur (checkpoint CHECKPOINT_DIR/<run_id>)
     ve Kafka'yı okumaya başlayana kadar beklenir (producer'dan önce hazır olmalı).
  2. runs tablosuna 'running' satırı yazılır.
  3. SUMO + producer (sumo-producer) koşuyu çalıştırır; koşu sonu işaretiyle son pencereler kapanır.
  4. Son pencereler ClickHouse'a gelene kadar beklenir.
  5. Süreklilik özeti alınır (raw_continuity, window_continuity), runs satırı 'finished'/'failed' olur,
     özet experiments/results/runs.csv dosyasına eklenir.
  6. SUMO'nun yolculuk çıktısından (sim/output/<run_id>_tripinfo.xml) trafik metrikleri hesaplanıp
     aynı satıra eklenir (experiments/tripinfo.py).

Senaryolar ve seed'ler sim/scenarios/<senaryo>/<senaryo>_seed<N>.sumocfg dosyalarından bulunur.
Yalnızca Python standart kütüphanesi kullanır; Docker ve ClickHouse'a (HTTP) bilgisayardan erişir.

Kullanım (repo kökünden):
  python experiments/run_matrix.py --dry-run                         # planı göster, çalıştırma
  python experiments/run_matrix.py --modes fixed                     # 3 senaryo × 3 seed, sabit zamanlı
  python experiments/run_matrix.py --scenarios normal --seeds 11 --modes fixed --end 900   # kısa deneme
"""
import argparse
import csv
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from tripinfo import FIELDS as TRIP_FIELDS, summarize

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results" / "runs.csv"
CSV_FIELDS = ["run_id", "scenario", "seed", "control_mode", "sim_speed", "end_s", "status", "records",
              "missing_seq", "duplicate_seq", "windows", "incomplete_windows", "spark_p95_ms",
              "started_utc", "ended_utc"] + TRIP_FIELDS
SIM_OUTPUT = ROOT / "sim" / "output"


# ---------------------------------------------------------------- ayarlar
def load_env():
    env = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k in env})
    return env


def discover():
    """{senaryo: [seed, ...]} — sim/scenarios altındaki .sumocfg dosyalarından."""
    found = {}
    for cfg in sorted((ROOT / "sim" / "scenarios").glob("*/*_seed*.sumocfg")):
        m = re.fullmatch(r"(.+)_seed(\d+)\.sumocfg", cfg.name)
        if m and m.group(1) == cfg.parent.name:
            found.setdefault(m.group(1), []).append(int(m.group(2)))
    return found


def parse_args(found):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--scenarios", default=",".join(found), help="virgülle ayrılmış (varsayılan: hepsi)")
    p.add_argument("--seeds", default="", help="virgülle ayrılmış (varsayılan: senaryonun tüm seed'leri)")
    p.add_argument("--modes", default="fixed,adaptive", help="fixed, adaptive ya da ikisi")
    p.add_argument("--end", type=float, help="simülasyon süresi (varsayılan: scenarios.yaml → duration_s)")
    p.add_argument("--speed", type=float, help="SIM_SPEED (varsayılan: .env)")
    p.add_argument("--dry-run", action="store_true", help="yalnızca planı göster")
    return p.parse_args()


# ---------------------------------------------------------------- ClickHouse (HTTP)
class ClickHouse:
    def __init__(self, env):
        self.url = f"http://localhost:{env.get('CLICKHOUSE_HTTP_PORT', '8123')}/?database={env['CLICKHOUSE_DB']}"
        self.headers = {"X-ClickHouse-User": env["CLICKHOUSE_USER"], "X-ClickHouse-Key": env["CLICKHOUSE_PASSWORD"]}

    def run(self, sql):
        req = urllib.request.Request(self.url, data=sql.encode("utf-8"), headers=self.headers)
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.read().decode("utf-8").strip()

    def row(self, sql):
        out = self.run(sql + " FORMAT JSONEachRow")
        return json.loads(out.splitlines()[0]) if out else {}


def q(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


# ---------------------------------------------------------------- Docker
def compose(*args, env_extra=None, check=True):
    cmd = ["docker", "compose", *args]
    print("  $", " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=ROOT, env={**os.environ, **(env_extra or {})}, check=check).returncode


def services():
    out = subprocess.run(["docker", "compose", "--profile", "sim", "config", "--services"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    return set(out.split())


def wait_until(check, timeout_s, every_s=3):
    end = time.time() + timeout_s
    while time.time() < end:
        if check():
            return True
        time.sleep(every_s)
    return False


# ---------------------------------------------------------------- tek koşu
def run_one(ch, scenario, seed, mode, a, sim_speed):
    started = datetime.now(timezone.utc)
    run_id = f"{scenario}_s{seed}_{mode}_{started.strftime('%Y%m%dT%H%M%S')}"
    cfg = f"sim/scenarios/{scenario}/{scenario}_seed{seed}.sumocfg"
    print(f"\n=== {run_id}", flush=True)

    # 1. Spark: koşuya özel RUN_ID ile yeniden oluştur, Kafka'yı okumaya başlayana kadar bekle
    compose("up", "-d", "--no-deps", "--force-recreate", "--wait", "spark-streaming", env_extra={"RUN_ID": run_id})
    if not wait_until(lambda: ch.run(f"SELECT count() FROM spark_progress WHERE run_id = {q(run_id)}") != "0", 120):
        print("  ! Spark ilerleme kaydı gelmedi; yine de devam ediliyor", flush=True)

    # 2. runs: running
    ch.run(f"INSERT INTO runs (run_id, scenario, seed, control_mode, sim_speed, status, started_at) "
           f"SELECT {q(run_id)}, {q(scenario)}, {seed}, {q(mode)}, {sim_speed}, 'running', now64(3)")

    # 3. SUMO + producer
    cmd = ["run", "--rm", "-e", f"SIM_CONFIG={cfg}", "-e", f"CONTROL_MODE={mode}", "-e", f"RUN_ID={run_id}",
           "sumo-producer", "python", "producer/sim_runner.py", "--run-id", run_id, "--mode", mode,
           "--speed", str(sim_speed)]
    if a.end is not None:
        cmd += ["--end", str(a.end)]
    code = compose(*cmd, check=False)

    # 4. Son pencereler: pencere sayısı iki ölçümde değişmeyene kadar bekle
    counts = []

    def settled():
        counts.append(ch.run(f"SELECT count() FROM metrics WHERE run_id = {q(run_id)}"))
        return len(counts) >= 3 and counts[-1] == counts[-2] == counts[-3] and counts[-1] != "0"
    wait_until(settled, 90, every_s=5)

    # 5. Özet + runs: finished/failed
    raw = ch.row(f"SELECT records, missing_seq, duplicate_seq FROM raw_continuity WHERE run_id = {q(run_id)}")
    win = ch.row(f"SELECT count() AS windows, countIf(incomplete) AS incomplete_windows, "
                 f"round(quantile(0.95)(spark_ms)) AS spark_p95_ms FROM window_continuity WHERE run_id = {q(run_id)}")
    status = "finished" if code == 0 else "failed"
    ch.run(f"INSERT INTO runs (run_id, scenario, seed, control_mode, sim_speed, status, started_at, ended_at) "
           f"SELECT run_id, scenario, seed, control_mode, sim_speed, {q(status)}, started_at, now64(3) "
           f"FROM runs FINAL WHERE run_id = {q(run_id)}")
    result = {"run_id": run_id, "scenario": scenario, "seed": seed, "control_mode": mode, "sim_speed": sim_speed,
              "end_s": a.end if a.end is not None else "", "status": status, **raw, **win,
              "started_utc": started.strftime("%Y-%m-%d %H:%M:%S"),
              "ended_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")}
    # 6. Trafik metrikleri (SUMO tripinfo)
    tripinfo = SIM_OUTPUT / f"{run_id}_tripinfo.xml"
    if tripinfo.exists():
        result.update(summarize(tripinfo, a.end))
    else:
        print(f"  ! tripinfo dosyası yok: {tripinfo.relative_to(ROOT)}", flush=True)
    write_result(result)
    print(f"  -> {status}: kayıt={raw.get('records')} kayıp={raw.get('missing_seq')} "
          f"pencere={win.get('windows')} eksik={win.get('incomplete_windows')} "
          f"spark_p95={win.get('spark_p95_ms')} ms  bekleme={result.get('avg_waiting_s')} sn "
          f"toplam_gecikme={result.get('avg_total_delay_s')} sn", flush=True)
    return result


def write_result(result):
    """runs.csv'ye satır ekler. Dosya eski sütunlarla yazılmışsa önce yeni başlıkla yeniden yazılır
    (eski satırlar korunur, yeni sütunları boş kalır); böylece sütunlar kaymaz."""
    RESULTS.parent.mkdir(parents=True, exist_ok=True)
    if RESULTS.exists():
        with RESULTS.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            header, old = reader.fieldnames, list(reader)
        if header != CSV_FIELDS:
            with RESULTS.open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction="ignore")
                w.writeheader()
                w.writerows(old)
    new_file = not RESULTS.exists()
    with RESULTS.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if new_file:
            w.writeheader()
        w.writerow(result)


# ---------------------------------------------------------------- ana akış
def main():
    found = discover()
    a = parse_args(found)
    env = load_env()
    sim_speed = a.speed if a.speed is not None else float(env.get("SIM_SPEED", "5"))
    modes = [m.strip() for m in a.modes.split(",") if m.strip()]
    wanted_seeds = {int(s) for s in a.seeds.split(",") if s.strip()}

    plan = []
    for sc in [s.strip() for s in a.scenarios.split(",") if s.strip()]:
        if sc not in found:
            sys.exit(f"Senaryo bulunamadı: {sc} (mevcut: {', '.join(found)})")
        for seed in found[sc]:
            if not wanted_seeds or seed in wanted_seeds:
                plan += [(sc, seed, m) for m in modes]

    sim_s = a.end if a.end is not None else 3600
    print(f"Plan: {len(plan)} koşu, her biri ~{sim_s / sim_speed / 60:.1f} dk (SIM_SPEED={sim_speed:g})")
    for sc, seed, m in plan:
        print(f"  {sc:12s} seed {seed:<3d} {m}")
    if a.dry_run or not plan:
        return

    if "adaptive" in modes and "controller" not in services():
        print("\n! 'controller' servisi henüz yok (karar servisi, Hafta 3 – A): adaptive koşular atlanacak.")
        plan = [p for p in plan if p[2] != "adaptive"]

    ch = ClickHouse(env)
    results = [run_one(ch, sc, seed, m, a, sim_speed) for sc, seed, m in plan]

    print("\nÖzet:")
    for r in results:
        print(f"  {r['run_id']:45s} {r['status']:9s} pencere={r.get('windows')} eksik={r.get('incomplete_windows')} "
              f"kayıp={r.get('missing_seq')}")
    print(f"Sonuçlar: {RESULTS.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
