"""Pilih tahap lewat argumen spark-submit. Tahap akhir (default) adalah iceberg."""
import argparse
import time

from pyspark.sql import SparkSession, functions as F

TABLE = "demo.streaming.transactions"
CHECKPOINTS = {
    "raw": "kafka_raw_console", "parsed": "kafka_parsed_console",
    "tumbling": "window_tumbling", "sliding": "window_sliding",
    "watermark": "window_watermark", "iceberg": "kafka_iceberg_raw",
}


def session(name, iceberg=True):
    builder = SparkSession.builder.appName(name)
    if iceberg:
        builder = builder.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        for key, value in {
            "": "org.apache.iceberg.spark.SparkCatalog", ".type": "rest",
            ".uri": "http://rest:8181", ".warehouse": "s3://warehouse/",
            ".io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            ".s3.endpoint": "http://minio:9000", ".s3.path-style-access": "true",
        }.items():
            builder = builder.config("spark.sql.catalog.demo" + key, value)
    spark = builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main(stage):
    spark = session("Praktikum 10 - " + stage, stage == "iceberg")
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", "transactions").option("startingOffsets", "latest").load())
    df = source.selectExpr("CAST(value AS STRING) AS pesan")
    if stage != "raw":
        schema = "transaction_id STRING, event_time STRING, amount BIGINT, category STRING, payment_method STRING"
        df = (df.select(F.from_json("pesan", schema).alias("t")).select("t.*")
              .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd'T'HH:mm:ssX"))
              .na.drop(subset=["event_time", "transaction_id", "amount", "category"]))
    aggregate = stage in ("tumbling", "sliding", "watermark")
    if aggregate:
        if stage == "watermark":
            df = df.withWatermark("event_time", "2 minutes")
        slide = "5 minutes" if stage == "tumbling" else "2 minutes"
        df = (df.groupBy(F.window("event_time", "5 minutes", slide), "category")
              .agg(F.count("*").alias("jumlah_transaksi"), F.sum("amount").alias("total_amount"))
              .selectExpr("window.start AS window_start", "window.end AS window_end",
                          "category", "jumlah_transaksi", "total_amount"))
    writer = df.writeStream.option("checkpointLocation", "/home/iceberg/lab/checkpoints/" + CHECKPOINTS[stage])
    if stage == "iceberg":
        spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.streaming")
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {TABLE} (
            transaction_id STRING, event_time TIMESTAMP, amount BIGINT,
            category STRING, payment_method STRING) USING iceberg""")
        print("[OK] Tabel", TABLE, "siap", flush=True)
        query = writer.format("iceberg").outputMode("append").trigger(processingTime="30 seconds").toTable(TABLE)
    else:
        query = writer.format("console").outputMode("update" if aggregate else "append").option("truncate", "false").start()
    while query.isActive and query.lastProgress is None:
        time.sleep(1)
    if query.isActive:
        print("[SIAP]", stage, "aktif. Kirim pesan tahap ini sekarang.", flush=True)
    query.awaitTermination()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", nargs="?", choices=CHECKPOINTS, default="iceberg")
    main(parser.parse_args().stage)
