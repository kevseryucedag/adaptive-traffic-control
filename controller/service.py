"""
Karar servisi (docs/contracts.md Bölüm 3, 9).

traffic.metrics'i okur, controller/logic.py kurallarıyla karar verir ve kararı signal.commands'a yazar (t2).
Kararlar ClickHouse'a Kafka Engine ile (decisions tablosu) kendiliğinden kaydedilir.
Spark'tan bağımsız, sürekli çalışan bir servistir; her koşu run_id ile ayrı izlenir.

Ayarlar (ortam değişkeni):
  KAFKA_BOOTSTRAP   Kafka adresi (container içinde kafka:9092)
  TOPIC_METRICS     traffic.metrics topic adı
  TOPIC_COMMANDS    signal.commands topic adı
  CONFIG_DIR        thresholds.yaml ve network.yaml klasörü
  CONTROLLER_GROUP  Kafka tüketici grubu (varsayılan: decision-service)
"""
import json
import os
import signal
import sys
from pathlib import Path

import yaml
from confluent_kafka import Consumer, Producer

from logic import Controller


def load_config(config_dir):
    th = yaml.safe_load((config_dir / "thresholds.yaml").read_text(encoding="utf-8"))
    nw = yaml.safe_load((config_dir / "network.yaml").read_text(encoding="utf-8"))
    junctions = {j["id"]: {"fixed": str(j["programs"]["fixed"]), "alternatives": list(j["programs"]["alternatives"])}
                 for j in nw["junctions"]}
    return th["control"], junctions


def main():
    env = os.environ
    bootstrap, t_metrics, t_commands = env["KAFKA_BOOTSTRAP"], env["TOPIC_METRICS"], env["TOPIC_COMMANDS"]
    control_cfg, junctions = load_config(Path(env.get("CONFIG_DIR", "config")))
    ctl = Controller(control_cfg, junctions)

    consumer = Consumer({"bootstrap.servers": bootstrap,
                         "group.id": env.get("CONTROLLER_GROUP", "decision-service"),
                         "auto.offset.reset": "latest",
                         "enable.auto.commit": True})
    producer = Producer({"bootstrap.servers": bootstrap, "client.id": "decision-service"})
    consumer.subscribe([t_metrics])
    print(f"[controller] {t_metrics} -> {t_commands}  N={ctl.n_enter}  "
          f"giriş={control_cfg['hysteresis']['enter_level']}  çıkış={control_cfg['hysteresis']['exit_level']}"
          f"(M={ctl.n_exit})  min_aralık={ctl.min_interval_s:g}s  kavşaklar={','.join(junctions)}", flush=True)

    running = True

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[controller] Kafka hatası: {msg.error()}", file=sys.stderr, flush=True)
                continue
            try:
                m = json.loads(msg.value())
            except (ValueError, TypeError):
                continue                      # bozuk kayıt: atla
            cmd = ctl.on_metric(m)
            if cmd:
                producer.produce(t_commands, key=cmd["junction_id"], value=json.dumps(cmd, ensure_ascii=False))
                producer.flush(5)
                print(f"[controller] {cmd['run_id']} {cmd['junction_id']} {cmd['old_program_id']} -> "
                      f"{cmd['new_program_id']} ({cmd['reason']}, pencere_sonu={cmd['window_end']:g})", flush=True)
            producer.poll(0)
    finally:
        consumer.close()
        producer.flush(5)


if __name__ == "__main__":
    main()