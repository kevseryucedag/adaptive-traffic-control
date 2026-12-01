"""
Test verisi üretici: traffic.raw'a sözleşmeye uygun, sonucu önceden bilinen kayıtlar gönderir.
Producer hazır olmadan Spark pencere hesabını doğrulamak içindir (gerçek deneylerde kullanılmaz).

Senaryo (sim_time 0..150, her dedektör her saniye):
  J1: 4 dedektör (e2_J1_1 yan, diğerleri ana)
      [0,30)  : her dedektörde 1 duran araç, doluluk 5   -> kuyruk 4,  düzey low
      [30,60) : 3 duran, yan doluluk 10 / ana 50          -> kuyruk 12, doluluk 40, düzey medium
      [60,90) : 5 duran, yan 20 / ana 80                  -> kuyruk 20, doluluk 65, düzey high
      [90,150): 0 duran, doluluk 0                        -> düzey low
  J2: 2 dedektör (ikisi de ana), duran yok, doluluk 2, bekleme ölçümü yok (null) -> yan doluluk null

Çalıştırma (spark-streaming çalışırken):
  docker compose exec spark-streaming /opt/spark/bin/spark-submit /opt/app/tools/send_test_raw.py
"""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RUN_ID = os.environ.get("TEST_RUN_ID", "test_s0_fixed_dev")
T_END = 150


def j1_row(t, det, side):
    if t < 30:
        halt, occ = 1, 5.0
    elif t < 60:
        halt, occ = 3, (10.0 if side else 50.0)
    elif t < 90:
        halt, occ = 5, (20.0 if side else 80.0)
    else:
        halt, occ = 0, 0.0
    veh = halt + 1 if t < 90 else 0
    return dict(junction_id="J1", detector_id=det, approach="side" if side else "main",
                vehicle_count=veh, halting_veh=halt, jam_length_m=7.0 * halt, occupancy_pct=occ,
                mean_speed_mps=2.0 if veh else None, wait_s=5.0 if veh else None,
                accum_wait_s=8.0 if veh else None)


def j2_row(t, det):
    return dict(junction_id="J2", detector_id=det, approach="main", vehicle_count=1, halting_veh=0,
                jam_length_m=0.0, occupancy_pct=2.0, mean_speed_mps=10.0, wait_s=None, accum_wait_s=None)


def main():
    spark = SparkSession.builder.appName("send-test-raw").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    rows, seq, now = [], 0, int(time.time() * 1000)
    for t in range(T_END + 1):
        recs = [j1_row(t, "e2_J1_1", True)] + [j1_row(t, f"e2_J1_{i}", False) for i in (2, 3, 4)]
        recs += [j2_row(t, "e2_J2_1"), j2_row(t, "e2_J2_2")]
        for r in recs:
            seq += 1
            r.update(run_id=RUN_ID, seq=seq, sim_time=float(t), t0=now + t,
                     active_program="fixed", tl_phase=0)
            rows.append(r)

    df = spark.createDataFrame(rows)
    (df.select(F.col("junction_id").alias("key"),
               F.to_json(F.struct(*[F.col(c) for c in df.columns]), {"ignoreNullFields": "false"}).alias("value"))
       .write.format("kafka")
       .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
       .option("topic", os.environ["TOPIC_RAW"])
       .save())
    print(f"{len(rows)} test kaydı gönderildi (run_id={RUN_ID}, sim_time 0..{T_END})")


if __name__ == "__main__":
    main()