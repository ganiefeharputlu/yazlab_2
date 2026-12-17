"""Spark Structured Streaming ana işi.

Akış: Kafka (traffic.raw) -> JSON çöz -> kavşak bazlı pencere göstergeleri -> ClickHouse + Kafka (traffic.metrics)
Kontrol kararı burada verilmez; karar servisi traffic.metrics topic'ini okuyarak eşikleri uygular.
"""

from pyspark.sql import SparkSession

import config
from sinks import PipelineStatsListener, write_batch
from transform import aggregate_windows, parse_raw


def main() -> None:
    spark = (
        SparkSession.builder.appName("traffic-metrics")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(PipelineStatsListener())

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.TOPIC_RAW)
        .option("startingOffsets", config.STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )

    metrics = aggregate_windows(parse_raw(raw_stream))

    query = (
        metrics.writeStream
        # append: bir pencere kapanınca (watermark geçince) yalnızca bir kez yazılır, ClickHouse'ta tekrar satır olmaz
        .outputMode("append")
        .foreachBatch(write_batch)
        .option("checkpointLocation", config.CHECKPOINT_DIR)
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )
    print(f"Spark işi başladı: {config.TOPIC_RAW} -> pencere={config.WINDOW_DURATION} "
          f"watermark={config.WATERMARK}", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    main()
