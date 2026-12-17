"""Ham trafik kayıtlarını çözüp kavşak düzeyinde pencere göstergeleri üretir.

ÖNEMLİ: Burada yalnızca analiz yapılır. Yoğunluk seviyesi (düşük/orta/yüksek) ve sinyal planı
kararı Spark'ta VERİLMEZ; bunlar ayrı karar servisinin işidir (analiz ve kontrol katmanları ayrı).
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

import config

# traffic.raw mesajının şeması (taslak veri sözleşmesi; gerçek producer ile netleşince güncellenir)
RAW_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("scenario", StringType()),
    StructField("mode", StringType()),
    StructField("seed", IntegerType()),
    StructField("sim_time", LongType()),
    StructField("event_time", LongType()),       # producer'ın veriyi ürettiği an (epoch ms)
    StructField("intersection_id", StringType()),
    StructField("lane_id", StringType()),
    StructField("halting_count", IntegerType()),
    StructField("vehicle_count", IntegerType()),
    StructField("mean_speed", DoubleType()),
    StructField("waiting_time", DoubleType()),
    StructField("occupancy", DoubleType()),
    StructField("current_program", StringType()),
])

METRIC_COLUMNS = [
    "window_start", "window_end", "run_id", "scenario", "mode", "seed", "intersection_id",
    "queue_length", "max_queue_length", "avg_wait_time", "avg_speed", "occupancy",
    "avg_vehicle_count", "record_count", "last_event_time",
]


def parse_raw(kafka_df: DataFrame) -> DataFrame:
    """Kafka'dan gelen ham satırdaki JSON'u sütunlara açar; bozuk kayıtları atar."""
    parsed = kafka_df.select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r")).select("r.*")
    return (
        parsed
        .where(F.col("intersection_id").isNotNull() & F.col("event_time").isNotNull())
        .withColumn("event_ts", (F.col("event_time") / 1000).cast("timestamp"))
    )


def aggregate_windows(raw: DataFrame) -> DataFrame:
    """Her kavşak için kısa zaman penceresinde trafik göstergelerini hesaplar.

    Göstergeler kavşağın şeritleri ve pencere içindeki saniyeler üzerinden ortalamadır.
    """
    return (
        raw
        .withWatermark("event_ts", config.WATERMARK)
        .groupBy(
            F.window("event_ts", config.WINDOW_DURATION, config.SLIDE_DURATION),
            "run_id", "scenario", "mode", "seed", "intersection_id",
        )
        .agg(
            F.avg("halting_count").alias("queue_length"),
            F.max("halting_count").alias("max_queue_length"),
            F.avg("waiting_time").alias("avg_wait_time"),
            F.avg("mean_speed").alias("avg_speed"),
            F.avg("occupancy").alias("occupancy"),
            F.avg("vehicle_count").alias("avg_vehicle_count"),
            F.count("*").alias("record_count"),
            F.max("event_ts").alias("last_event_time"),   # penceredeki en son verinin üretilme anı (gecikme ölçümü için)
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "run_id", "scenario", "mode", "seed", "intersection_id",
            "queue_length", "max_queue_length", "avg_wait_time", "avg_speed", "occupancy",
            "avg_vehicle_count", "record_count", "last_event_time",
        )
    )
