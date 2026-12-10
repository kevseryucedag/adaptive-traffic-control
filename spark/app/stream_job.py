"""
Spark Structured Streaming: traffic.raw -> kavşak bazlı pencere göstergeleri -> traffic.metrics
(docs/contracts.md Bölüm 6, 7, 8).

Akış:
  1. traffic.raw okunur, sözleşmedeki şemaya göre ayrıştırılır.
  2. Olay zamanı = sim_time (SUMO saati). Watermark config/thresholds.yaml'dan.
  3. Aşama 1: her kavşak için her simülasyon saniyesinde dedektörler toplanır
     (ör. o saniyedeki kavşak kuyruğu = dedektörlerdeki duran araç toplamı).
  4. Aşama 2: saniyelik değerler pencereye (varsayılan 30 sn tumbling) toplanır;
     ortalama/maksimum kuyruk, araç ağırlıklı bekleme ve hız, doluluk (tüm/ana/yan) hesaplanır.
     En dolu yaklaşım: her dedektörün pencere boyunca ortalama doluluğu bulunur, en büyüğü ve onun
     yönü (main/side) yazılır (max_approach_occupancy_pct, max_approach).
  5. Düşük/orta/yüksek düzey, thresholds.yaml -> levels eşiklerine göre belirlenir.
  6. Sonuç traffic.metrics'e yazılır; t1 = yazma anı (epoch ms).
     ClickHouse bu topic'i Kafka Engine ile kendisi okur (Spark ClickHouse'a yazmaz).

Spark yalnızca düzeyi hesaplar; plan değiştirme kararı vermez (analiz ve kontrol ayrı).

Ortam değişkenleri:
  KAFKA_BOOTSTRAP, TOPIC_RAW, TOPIC_METRICS, CHECKPOINT_DIR, CONFIG_DIR   (zorunlu / varsayılanlı)
  RUN_ID            Koşu kimliği; checkpoint klasörü CHECKPOINT_DIR/RUN_ID olur (koşu izolasyonu).
                    Verilmezse her başlatmada yeni bir "dev-<zaman>" klasörü kullanılır.
  SPARK_TRIGGER_S   Mikro-batch aralığı (sn), varsayılan 1
  SPARK_SHUFFLE_PARTITIONS  varsayılan 4 (tek düğümde düşük tutmak gecikmeyi azaltır)
  TOPIC_SPARK_PROGRESS      Mikro-batch ilerleme bilgisinin yazılacağı topic (işlenen kayıt/saniye ölçümü)

İşlenen kayıt/saniye (proje dokümanı Bölüm 8, sistem metriği): Spark'ın her mikro-batch için ürettiği
ilerleme bilgisi (StreamingQueryProgress) TOPIC_SPARK_PROGRESS'e yazılır; ClickHouse spark_progress
tablosuna Kafka Engine ile alır (docs/contracts.md Bölüm 12).
"""
import json
import os
import time
from datetime import datetime
from pathlib import Path

import yaml
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

# ---------------------------------------------------------------- ayarlar
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC_RAW = os.environ["TOPIC_RAW"]
TOPIC_METRICS = os.environ["TOPIC_METRICS"]
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/checkpoints")
CONFIG_DIR = Path(os.environ.get("CONFIG_DIR", "/opt/config"))
RUN_ID = os.environ.get("RUN_ID") or time.strftime("dev-%Y%m%dT%H%M%S")
TRIGGER_S = float(os.environ.get("SPARK_TRIGGER_S", "1"))
SHUFFLE_PARTITIONS = os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4")
TOPIC_SPARK_PROGRESS = os.environ["TOPIC_SPARK_PROGRESS"]

TH = yaml.safe_load((CONFIG_DIR / "thresholds.yaml").read_text(encoding="utf-8"))
NW = yaml.safe_load((CONFIG_DIR / "network.yaml").read_text(encoding="utf-8"))

WIN = TH["window"]
WINDOW_S = int(WIN["duration_s"])
SLIDE_S = int(WIN.get("slide_s", WINDOW_S)) if WIN.get("type") == "sliding" else WINDOW_S
WATERMARK_S = int(WIN["watermark_s"])
LEVELS = TH["levels"]
WAIT_FIELD = LEVELS.get("wait_field", "wait_s")          # wait_s | accum_wait_s


def detector_count(junction):
    """network.yaml'daki dedektör listesi: düz ID listesi ya da {id, approach} nesneleri olabilir."""
    return len(junction.get("detectors") or [])


DETECTORS_PER_JUNCTION = {j["id"]: detector_count(j) for j in NW["junctions"]}

# ---------------------------------------------------------------- şema (contracts Bölüm 6)
RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("seq", LongType()),
    StructField("junction_id", StringType()),
    StructField("detector_id", StringType()),
    StructField("approach", StringType()),
    StructField("sim_time", DoubleType()),
    StructField("t0", LongType()),
    StructField("active_program", StringType()),
    StructField("tl_phase", IntegerType()),
    StructField("vehicle_count", IntegerType()),
    StructField("halting_veh", IntegerType()),
    StructField("jam_length_m", DoubleType()),
    StructField("occupancy_pct", DoubleType()),
    StructField("mean_speed_mps", DoubleType()),
    StructField("wait_s", DoubleType()),
    StructField("accum_wait_s", DoubleType()),
])


def level_index(value_col, thresholds):
    """0 = low, 1 = medium, 2 = high. Değer null ise 0."""
    return (F.when(value_col >= thresholds["high"], 2)
             .when(value_col >= thresholds["medium"], 1)
             .otherwise(0))


def weighted(num, den):
    """Araç ağırlıklı ortalama; ağırlık 0 ise null (contracts: ölçüm yoksa null)."""
    return F.when(den > 0, num / den)


def iso_to_epoch_ms(value):
    """Spark'ın ISO-8601 zamanını ('2026-12-01T18:42:01.123Z') epoch ms'ye çevirir."""
    if not value:
        return None
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def end_offsets(p):
    """İlerleme bilgisindeki Kafka bitiş offset'leri: {(topic, bölüm): offset}."""
    out = {}
    for src in p.get("sources") or []:
        end = src.get("endOffset")
        end = json.loads(end) if isinstance(end, str) and end else end
        if not isinstance(end, dict):
            continue
        for topic, parts in end.items():
            for part, off in (parts or {}).items():
                if isinstance(off, int) and off >= 0:
                    out[(topic, part)] = off
    return out


def rows_between(prev_end, end):
    """İki ardışık batch arasında Kafka'dan okunan kayıt sayısı (bitiş offset'lerinin farkı).

    Spark'ın batch içi numInputRows / startOffset değerleri foreachBatch + zincirli durumlu sorguda
    veriyi okuyan batch için 0 raporlanabiliyor (bu projede gözlendi). Ardışık bitiş offset'lerinin
    farkı ise Kafka'daki okuma konumunun gerçek ilerlemesini verir.
    """
    if prev_end is None:
        return 0                                       # ilk batch: karşılaştırılacak önceki konum yok
    return sum(max(0, off - prev_end[k]) for k, off in end.items() if k in prev_end)


def progress_record(p, prev_ts_ms, rows):
    """StreamingQueryProgress (dict) -> spark.progress mesajı (docs/contracts.md Bölüm 12).

    num_input_rows       : önceki batch'ten bu yana Kafka'dan okunan kayıt (bitiş offset farkı)
    processed_rows_per_s : num_input_rows / batch süresi  -> işlenen kayıt/saniye
    input_rows_per_s     : num_input_rows / önceki batch'ten bu yana geçen süre -> gelen kayıt/saniye
    """
    ts_ms = iso_to_epoch_ms(p.get("timestamp"))
    trigger_ms = (p.get("durationMs") or {}).get("triggerExecution")
    watermark_ms = iso_to_epoch_ms((p.get("eventTime") or {}).get("watermark"))
    elapsed_ms = (ts_ms - prev_ts_ms) if (ts_ms and prev_ts_ms and ts_ms > prev_ts_ms) else None
    return {
        "run_id": RUN_ID,
        "batch_id": p.get("batchId"),
        "ts": ts_ms,
        "num_input_rows": rows,
        "input_rows_per_s": round(rows * 1000.0 / elapsed_ms, 3) if elapsed_ms else None,
        "processed_rows_per_s": round(rows * 1000.0 / trigger_ms, 3) if trigger_ms else None,
        "trigger_ms": trigger_ms,
        # event_ts = timestamp_seconds(sim_time) olduğundan watermark'ın epoch saniyesi = simülasyon saniyesi
        "watermark_sim_s": watermark_ms / 1000.0 if watermark_ms is not None else None,
    }


def main():
    spark = (SparkSession.builder.appName("traffic-stream")
             .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"[spark] run_id={RUN_ID} pencere={WINDOW_S}s kayma={SLIDE_S}s watermark={WATERMARK_S}s "
          f"bekleme_alanı={WAIT_FIELD} dedektörler={DETECTORS_PER_JUNCTION}", flush=True)

    # -------------------------------------------------------- 1) oku ve ayrıştır
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC_RAW)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load()
           .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r"))
           .select("r.*")
           .where(F.col("sim_time").isNotNull())
           .withColumn("event_ts", F.timestamp_seconds(F.col("sim_time")))
           .withWatermark("event_ts", f"{WATERMARK_S} seconds")
           # Koşu sonu işareti (run_id boş, contracts.md Bölüm 6) watermark'ı ilerletip son pencereleri
           # kapatır, sonra bu filtreyle atılır. DİKKAT: Spark, olay zamanına (event_ts) dokunmayan
           # filtreleri watermark'ın ÖNÜNE taşır; o zaman işaret watermark'a ulaşmadan elenir.
           # Bu yüzden koşul event_ts'i de içeren tek bir VEYA ifadesidir. Eklenen kısım
           # (event_ts < 1970-01-01) hiçbir zaman doğru olmaz, yani filtrenin anlamını değiştirmez.
           .where((F.col("run_id").isNotNull() & (F.col("run_id") != "") & F.col("junction_id").isNotNull())
                  | (F.col("event_ts") < F.timestamp_seconds(F.lit(0)))))

    has_veh = F.col("vehicle_count") > 0
    wait_col = F.col(WAIT_FIELD)

    # -------------------------------------------------------- 2) aşama 1: kavşak × saniye
    per_second = (raw.groupBy(F.col("run_id"), F.col("junction_id"),
                              F.window("event_ts", "1 second").alias("sec"))
                  .agg(F.sum("halting_veh").alias("q"),
                       F.sum(F.when(F.col("wait_s").isNotNull(), F.col("wait_s") * F.col("vehicle_count"))).alias("w_num"),
                       F.sum(F.when(F.col("wait_s").isNotNull(), F.col("vehicle_count"))).alias("w_den"),
                       F.sum(F.when(F.col("accum_wait_s").isNotNull(), F.col("accum_wait_s") * F.col("vehicle_count"))).alias("aw_num"),
                       F.sum(F.when(F.col("accum_wait_s").isNotNull(), F.col("vehicle_count"))).alias("aw_den"),
                       F.sum(F.when(wait_col.isNotNull(), wait_col * F.col("vehicle_count"))).alias("lw_num"),
                       F.sum(F.when(wait_col.isNotNull(), F.col("vehicle_count"))).alias("lw_den"),
                       F.sum(F.when(F.col("mean_speed_mps").isNotNull() & has_veh,
                                    F.col("mean_speed_mps") * F.col("vehicle_count"))).alias("s_num"),
                       F.sum(F.when(F.col("mean_speed_mps").isNotNull() & has_veh, F.col("vehicle_count"))).alias("s_den"),
                       F.sum("occupancy_pct").alias("occ_sum"),
                       F.count("*").alias("rec"),
                       F.sum(F.when(F.col("approach") == "main", F.col("occupancy_pct"))).alias("main_sum"),
                       F.sum(F.when(F.col("approach") == "main", 1)).alias("main_n"),
                       F.sum(F.when(F.col("approach") == "side", F.col("occupancy_pct"))).alias("side_sum"),
                       F.sum(F.when(F.col("approach") == "side", 1)).alias("side_n"),
                       F.collect_list(F.struct("detector_id", "approach", "occupancy_pct")).alias("dets"),
                       F.max_by("active_program", "sim_time").alias("program"),
                       F.max("t0").alias("t0_max")))

    # -------------------------------------------------------- 3) aşama 2: kavşak × pencere
    if SLIDE_S != WINDOW_S:
        win = F.window(F.window_time("sec"), f"{WINDOW_S} seconds", f"{SLIDE_S} seconds")
    else:
        win = F.window(F.window_time("sec"), f"{WINDOW_S} seconds")

    windowed = (per_second.groupBy(F.col("run_id"), F.col("junction_id"), win.alias("w"))
                .agg(F.avg("q").alias("avg_queue_veh"),
                     F.max("q").alias("max_queue_veh"),
                     F.sum("w_num").alias("w_num"), F.sum("w_den").alias("w_den"),
                     F.sum("aw_num").alias("aw_num"), F.sum("aw_den").alias("aw_den"),
                     F.sum("lw_num").alias("lw_num"), F.sum("lw_den").alias("lw_den"),
                     F.sum("s_num").alias("s_num"), F.sum("s_den").alias("s_den"),
                     F.sum("occ_sum").alias("occ_sum"), F.sum("rec").alias("record_count"),
                     F.sum("main_sum").alias("main_sum"), F.sum("main_n").alias("main_n"),
                     F.sum("side_sum").alias("side_sum"), F.sum("side_n").alias("side_n"),
                     F.flatten(F.collect_list("dets")).alias("dets"),
                     F.max_by("program", "sec.end").alias("active_program"),
                     F.max("t0_max").alias("t0_max")))

    # En dolu yaklaşım: her dedektörün pencere ortalaması → en büyüğü (yapı ilk alana, occ'ye göre sıralanır).
    # Tüm dedektörlerin ortalaması boş yaklaşımlarla sulanır; tek bir yaklaşımdaki yoğunluğu (ör. yan yol) gizler.
    max_approach = F.expr("""
        array_max(transform(array_distinct(transform(dets, x -> x.detector_id)), d ->
            named_struct(
                'occ', aggregate(filter(dets, x -> x.detector_id = d), 0D,
                                 (acc, x) -> acc + coalesce(x.occupancy_pct, 0D))
                       / size(filter(dets, x -> x.detector_id = d)),
                'approach', filter(dets, x -> x.detector_id = d)[0].approach,
                'detector_id', d)))""")

    det_map = F.create_map(*[x for k, v in DETECTORS_PER_JUNCTION.items() for x in (F.lit(k), F.lit(v))])

    metrics = (windowed
               .withColumn("avg_occupancy_pct", F.col("occ_sum") / F.col("record_count"))
               .withColumn("main_occupancy_pct", F.coalesce(weighted(F.col("main_sum"), F.col("main_n")), F.lit(0.0)))
               .withColumn("side_occupancy_pct", weighted(F.col("side_sum"), F.col("side_n")))
               .withColumn("max_appr", max_approach)
               .withColumn("max_approach_occupancy_pct", F.col("max_appr.occ"))
               .withColumn("avg_wait_s", weighted(F.col("w_num"), F.col("w_den")))
               .withColumn("avg_accum_wait_s", weighted(F.col("aw_num"), F.col("aw_den")))
               .withColumn("level_wait", weighted(F.col("lw_num"), F.col("lw_den")))
               .withColumn("avg_speed_mps", weighted(F.col("s_num"), F.col("s_den")))
               .withColumn("level_idx", F.greatest(
                   level_index(F.col("avg_occupancy_pct"), LEVELS["occupancy_pct"]),
                   level_index(F.col("avg_queue_veh"), LEVELS["queue_len_veh"]),
                   level_index(F.coalesce(F.col("level_wait"), F.lit(0.0)), LEVELS["wait_s"])))
               .withColumn("level", F.element_at(F.array(F.lit("low"), F.lit("medium"), F.lit("high")),
                                                 F.col("level_idx") + 1))
               .withColumn("expected_count",
                           (F.coalesce(det_map[F.col("junction_id")], F.lit(0)) * F.lit(WINDOW_S)).cast("int"))
               .select("run_id", "junction_id",
                       F.col("w.start").cast("double").alias("window_start"),
                       F.col("w.end").cast("double").alias("window_end"),
                       F.round("avg_queue_veh", 3).alias("avg_queue_veh"),
                       F.col("max_queue_veh").cast("int").alias("max_queue_veh"),
                       F.round("avg_wait_s", 3).alias("avg_wait_s"),
                       F.round("avg_accum_wait_s", 3).alias("avg_accum_wait_s"),
                       F.round("avg_speed_mps", 3).alias("avg_speed_mps"),
                       F.round("avg_occupancy_pct", 3).alias("avg_occupancy_pct"),
                       F.round("main_occupancy_pct", 3).alias("main_occupancy_pct"),
                       F.round("side_occupancy_pct", 3).alias("side_occupancy_pct"),
                       F.round("max_approach_occupancy_pct", 3).alias("max_approach_occupancy_pct"),
                       F.col("max_appr.approach").alias("max_approach"),
                       F.col("max_appr.detector_id").alias("max_approach_detector"),
                       "level", "active_program",
                       F.col("record_count").cast("int").alias("record_count"),
                       "expected_count", "t0_max"))

    # -------------------------------------------------------- 4) Kafka'ya yaz (t1 = yazma anı)
    def write_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        t1 = int(time.time() * 1000)
        out = batch_df.withColumn("t1", F.lit(t1))
        (out.select(F.col("junction_id").alias("key"),
                    F.to_json(F.struct(*[F.col(c) for c in out.columns]),
                              {"ignoreNullFields": "false"}).alias("value"))
            .write.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("topic", TOPIC_METRICS)
            .save())
        print(f"[spark] batch={batch_id} pencere_kaydı={out.count()} t1={t1}", flush=True)

    query = (metrics.writeStream
             .outputMode("append")
             .foreachBatch(write_batch)
             .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, RUN_ID))
             .trigger(processingTime=f"{TRIGGER_S} seconds")
             .start())

    # -------------------------------------------------------- 5) işlenen kayıt/saniye -> spark.progress
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP,
                             key_serializer=lambda k: k.encode("utf-8"),
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    last_batch, prev_ts, prev_end = -1, None, None
    while query.isActive:
        try:
            for p in query.recentProgress:
                if p.get("batchId", -1) > last_batch:
                    end = end_offsets(p)
                    rec = progress_record(p, prev_ts, rows_between(prev_end, end))
                    producer.send(TOPIC_SPARK_PROGRESS, key=RUN_ID, value=rec)
                    last_batch, prev_ts = p["batchId"], rec["ts"]
                    prev_end = end or prev_end
            producer.flush()
        except Exception as exc:  # ölçüm hatası analiz akışını durdurmasın
            print(f"[spark] ilerleme bilgisi gönderilemedi: {exc}", flush=True)
        time.sleep(1)

    query.awaitTermination()


if __name__ == "__main__":
    main()