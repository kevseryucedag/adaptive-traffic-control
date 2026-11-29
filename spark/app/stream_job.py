"""
Hafta 1 duman testi: Kafka traffic.raw topic'ini dinler, gelen mesajları konsola yazar.
Hafta 2'de bu dosya pencere bazlı kavşak göstergeleri (traffic.metrics) ile değiştirilecek.
Tüm ayarlar ortam değişkenlerinden okunur.
"""
import os
from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC_RAW = os.environ["TOPIC_RAW"]
CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/opt/checkpoints")

spark = SparkSession.builder.appName("traffic-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC_RAW)
    .option("startingOffsets", "latest")
    .load()
)

query = (
    raw.selectExpr("CAST(value AS STRING) AS value", "timestamp")
    .writeStream.format("console")
    .option("truncate", False)
    .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "smoke-test"))
    .start()
)

query.awaitTermination()