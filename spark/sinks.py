"""Spark sonuçlarının yazıldığı yerler: ClickHouse (arşiv), Kafka traffic.metrics (karar servisi için)
ve hat sağlığı istatistiği (saniyede işlenen kayıt)."""

from datetime import datetime, timezone

import clickhouse_connect
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

import config
from transform import METRIC_COLUMNS

# Son işlenen pencerenin run_id'si (hat istatistiğini bir koşuya bağlamak için)
_last_run_id = {"value": ""}


def _clickhouse():
    return clickhouse_connect.get_client(
        host=config.CLICKHOUSE_HOST, port=config.CLICKHOUSE_PORT,
        username=config.CLICKHOUSE_USER, password=config.CLICKHOUSE_PASSWORD,
        database=config.CLICKHOUSE_DB,
    )


def _utc(value):
    """Spark oturumu UTC'de çalışır; ClickHouse'a zaman dilimi belli (aware) tarih gönderilir."""
    return value.replace(tzinfo=timezone.utc) if value is not None and value.tzinfo is None else value


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Biten her pencere grubu için çağrılır: ClickHouse'a ve traffic.metrics topic'ine yazar."""
    df = batch_df.withColumn("processed_at", F.current_timestamp()).persist()
    try:
        rows = df.collect()
        if not rows:
            return
        _last_run_id["value"] = rows[-1]["run_id"]

        # 1) ClickHouse (arşiv + Grafana)
        columns = METRIC_COLUMNS + ["processed_at"]
        time_cols = {"window_start", "window_end", "last_event_time", "processed_at"}
        data = [[_utc(r[c]) if c in time_cols else r[c] for c in columns] for r in rows]
        _clickhouse().insert("traffic_metrics", data, column_names=columns)

        # 2) Kafka traffic.metrics (karar servisi bunu okur). Zamanlar epoch milisaniye olarak gider.
        payload = df.select(
            F.col("intersection_id").alias("key"),
            F.to_json(F.struct(
                *[F.col(c) for c in METRIC_COLUMNS if c not in time_cols],
                *[(F.col(c).cast("double") * 1000).cast("long").alias(f"{c}_ms") for c in sorted(time_cols)],
            )).alias("value"),
        )
        (payload.write.format("kafka")
            .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
            .option("topic", config.TOPIC_METRICS)
            .save())
        print(f"[batch {batch_id}] {len(rows)} pencere özeti yazıldı", flush=True)
    finally:
        df.unpersist()


class PipelineStatsListener(StreamingQueryListener):
    """Her mikro-grupta işlenen kayıt/saniyeyi ClickHouse pipeline_stats tablosuna yazar."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        progress = event.progress
        if not progress.numInputRows:
            return
        try:
            _clickhouse().insert(
                "pipeline_stats",
                [[datetime.now(timezone.utc), _last_run_id["value"],
                  float(progress.processedRowsPerSecond or 0.0), int(progress.numInputRows)]],
                column_names=["ts", "run_id", "records_per_second", "batch_rows"],
            )
        except Exception as exc:  # istatistik yazılamazsa asıl işi durdurma
            print(f"[uyarı] pipeline_stats yazılamadı: {exc}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass
