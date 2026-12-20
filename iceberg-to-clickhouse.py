import os
from datetime import timezone
import sys
import time

import clickhouse_connect
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SOURCE = "demo.streaming.transactions"
TARGET = "analytics.transactions"

COLUMNS = [
    "transaction_id",
    "event_time",
    "amount",
    "category",
    "payment_method",
]

BATCH_SIZE = 1000

def create_spark():
    spark = (
        SparkSession.builder
        .appName("Iceberg to ClickHouse")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.demo", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.demo.type", "rest")
        .config("spark.sql.catalog.demo.uri", "http://rest:8181")
        .config("spark.sql.catalog.demo.warehouse", "s3://warehouse/")
        .config("spark.sql.catalog.demo.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.demo.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.demo.s3.path-style-access", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark

def read_source(spark):
    df = spark.table(SOURCE).select(*COLUMNS)
    df.printSchema()
    df.show(5, truncate=False)

    wajib_kosong = (
        F.col("transaction_id").isNull()
        | F.col("event_time").isNull()
        | F.col("amount").isNull()
    )

    stats = df.agg(
        F.count("*").alias("n"),
        F.sum(F.col("amount").cast("decimal(38,0)")).alias("total"),
        F.countDistinct("transaction_id").alias("unique_ids"),
        F.count(F.when(wajib_kosong, 1)).alias("invalid"),
    ).first()

    print("ICEBERG_SOURCE_COUNT:", stats.n)
    print("SOURCE_TOTAL:", stats.total)
    print("SOURCE_UNIQUE_IDS:", stats.unique_ids)
    print("INVALID_ROWS:", stats.invalid)

    if stats.n == 0 or stats.invalid > 0:
        raise ValueError("Tabel sumber kosong atau ada kolom wajib yang bernilai null.")

    return df, stats

def connect_clickhouse():
    client = clickhouse_connect.get_client(
        host="clickhouse",
        port=8123,
        username="labadmin",
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="analytics",
    )

    print("Connection test:", client.query("SELECT 1").result_rows)
    return client
def load_batches(df, client):
    batch = []
    inserted = 0
    start = time.perf_counter()

    for row in df.toLocalIterator():
        timestamp = row["event_time"]
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        else:
            timestamp = timestamp.astimezone(timezone.utc)

        batch.append([
            row["transaction_id"],
            timestamp,
            row["amount"],
            row["category"],
            row["payment_method"],
        ])

        if len(batch) >= BATCH_SIZE:
            client.insert(TARGET, batch, column_names=COLUMNS)
            inserted += len(batch)
            print("Inserted:", inserted)
            batch = []

    if batch:
        client.insert(TARGET, batch, column_names=COLUMNS)
        inserted += len(batch)

    elapsed = time.perf_counter() - start
    print(f"LOADING_TIME: {elapsed:.2f} seconds")
    if elapsed > 0:
        print(f"THROUGHPUT: {inserted / elapsed:.2f} rows/s")

    return inserted

def main():
    spark = create_spark()
    client = None

    try:
        df, stats = read_source(spark)
        client = connect_clickhouse()

        before = client.query(
            f"SELECT count() FROM {TARGET}"
        ).result_rows[0][0]
        print("TARGET_BEFORE:", before)

        if "--refresh" not in sys.argv:
            print("CHECK ONLY: gunakan --refresh untuk memuat data")
            return

        client.command(f"TRUNCATE TABLE {TARGET}")
        inserted = load_batches(df, client)

        target_count, target_total, target_unique = client.query(
            f"""
            SELECT
                count(),
                sum(toDecimal128(amount, 0)),
                uniqExact(transaction_id)
            FROM {TARGET}
            """
        ).result_rows[0]

        print("RECORDS_INSERTED:", inserted)
        print("CLICKHOUSE_TARGET_COUNT:", target_count)
        print("TARGET_TOTAL:", target_total)
        print("TARGET_UNIQUE_IDS:", target_unique)

        if not (
            stats.n == inserted == target_count
            and stats.total == target_total
            and stats.unique_ids == target_unique
        ):
            raise RuntimeError("VALIDATION FAILED")

        print("VALIDATION: SUCCESS")

    finally:
        if client is not None:
            client.close()
        spark.stop()


if __name__ == "__main__":
    main()