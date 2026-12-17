# Spark Structured Streaming işi için imaj: resmi Spark + ClickHouse'a yazmak için Python kütüphanesi
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu

USER root
RUN pip3 install --no-cache-dir clickhouse-connect==1.14.0
RUN mkdir -p /tmp/.ivy /tmp/checkpoints && chown -R spark:spark /tmp/.ivy /tmp/checkpoints
WORKDIR /opt/app
COPY *.py /opt/app/
USER spark

# Kafka bağlayıcısı (--packages) ilk çalıştırmada internetten iner ve /tmp/.ivy içinde önbelleğe alınır.
# Küçük bir proje olduğu için Spark ayrı bir küme yerine bu konteyner içinde (local[2]) çalışır.
ENTRYPOINT ["/opt/spark/bin/spark-submit", \
    "--master", "local[2]", \
    "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10", \
    "--conf", "spark.jars.ivy=/tmp/.ivy", \
    "--conf", "spark.sql.shuffle.partitions=2", \
    "--conf", "spark.ui.enabled=false"]
CMD ["/opt/app/job.py"]
