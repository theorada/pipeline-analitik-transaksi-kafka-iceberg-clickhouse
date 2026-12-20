"""Baca transaksi yang sudah committed, lalu hitung ulang ringkasan kategori."""
from streaming_iceberg import TABLE, session

spark = session("Praktikum 10 - Summary")
summary = "demo.streaming.transactions_summary"
spark.sql(f"SELECT * FROM {TABLE} ORDER BY transaction_id").show(truncate=False)
spark.sql(f"SELECT COUNT(*) AS total_raw FROM {TABLE}").show()
spark.sql(f"""CREATE TABLE IF NOT EXISTS {summary} (
    category STRING, total_transactions BIGINT, total_amount BIGINT) USING iceberg""")
spark.sql(f"""INSERT OVERWRITE {summary}
    SELECT category, COUNT(*), SUM(amount) FROM {TABLE} GROUP BY category""")
spark.sql(f"SELECT * FROM {summary} ORDER BY category").show()
spark.sql(f"""SELECT committed_at, operation, snapshot_id FROM {summary}.snapshots
    ORDER BY committed_at DESC LIMIT 5""").show(truncate=False)
spark.stop()
