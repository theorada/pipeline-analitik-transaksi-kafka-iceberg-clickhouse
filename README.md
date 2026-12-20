# Analitik Transaksi dengan Kafka, Spark, Iceberg, dan ClickHouse

Proyek mata kuliah **Analitik dan Skalabilitas Data**, Universitas Pendidikan Nasional. Praktikum ini mengikuti perjalanan satu transaksi dari pesan Kafka sampai tersedia untuk kueri analitik di ClickHouse.

**Penyusun:** I Nyoman Theo Ardiles Rada · **NIM:** 42430018

## Alur data

1. Producer mengirim transaksi JSON ke topik Kafka `transactions`.
2. Spark Structured Streaming membaca pesan dan menulisnya ke tabel Iceberg `demo.streaming.transactions`. REST Catalog mengelola katalog, sementara MinIO menyimpan berkas data dan metadata.
3. Loader PySpark membaca tabel Iceberg dan memuat ulang tabel ClickHouse `analytics.transactions` secara batch. Karena loader dijalankan manual, sebuah transaksi dapat terlihat di Iceberg lebih dulu.

## Isi repositori

| Berkas | Fungsi |
| --- | --- |
| `docker-compose.yml` | Menjalankan Kafka, Kafka UI, MinIO, inisialisasi MinIO, REST Catalog, Spark, dan ClickHouse. |
| `streaming_iceberg.py` | Menjalankan writer Iceberg atau mode agregasi tumbling, sliding, dan watermark. |
| `iceberg_summary.py` | Membuat ringkasan transaksi dari tabel Iceberg. |
| `iceberg-to-clickhouse.py` | Memeriksa sumber dan target, memuat data, serta membandingkan jumlah baris, ID unik, dan total nominal. |
| `.env.example` | Template konfigurasi lokal untuk password MinIO dan ClickHouse. |

## Menjalankan praktikum

Jalankan perintah dari folder repositori dengan Docker Compose. Lingkungan praktikum memakai Spark 3.5.5, Scala 2.12, Kafka 4.1.1 dan ClickHouse 25.8.

### 1. Siapkan layanan

Salin konfigurasi contoh, lalu isi `MINIO_PASSWORD` dan `CLICKHOUSE_PASSWORD` di file `.env`. Untuk volume lama, gunakan kredensial yang cocok dengan volume tersebut.

```sh
cp -n .env.example .env
```

Setelah mengisi kedua nilai, jalankan:

```sh
docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose exec spark python3 -m pip install clickhouse-connect
```

Buka [MinIO Console](http://localhost:19001), masuk sebagai `labadmin`, dan buat bucket `warehouse` jika belum tersedia. Siapkan topik Kafka:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
```

### 2. Siapkan tabel tujuan

```sh
docker compose exec -T clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' <<'SQL'
CREATE DATABASE IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.transactions (
    transaction_id String,
    event_time DateTime64(6, 'UTC'),
    amount Int64,
    category LowCardinality(Nullable(String)),
    payment_method LowCardinality(Nullable(String))
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, transaction_id);
SQL
```

### 3. Kirim satu transaksi uji

Di terminal pertama, jalankan writer. Sesuaikan versi paket konektor jika versi Spark atau Scala berbeda.

```sh
docker compose exec -e TZ=UTC spark spark-submit --master 'local[2]' --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 /home/iceberg/lab/streaming_iceberg.py iceberg
```

Tunggu pesan `[SIAP] iceberg aktif`. Di terminal kedua, kirim satu pesan dengan ID baru untuk setiap pengujian.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic transactions <<'JSON'
{"transaction_id":"DEMO001","event_time":"2026-12-13T10:00:00Z","amount":250000,"category":"Electronics","payment_method":"QRIS"}
JSON
```

### 4. Periksa, muat, dan validasi

Sesudah micro-batch selesai, jalankan mode pemeriksaan di terminal kedua. Pastikan transaksi sudah masuk ke sumber dan `INVALID_ROWS` bernilai nol.

```sh
docker compose exec -e TZ=UTC spark spark-submit --master 'local[2]' /home/iceberg/lab/iceberg-to-clickhouse.py
```

Untuk menjalankan *full refresh*, hentikan writer dengan Ctrl+C setelah penulisan selesai. Opsi berikut mengosongkan **tabel target** sebelum memasukkan ulang seluruh data dari Iceberg. Tunggu keluaran `VALIDATION: SUCCESS`.

```sh
docker compose exec -e TZ=UTC spark spark-submit --master 'local[2]' /home/iceberg/lab/iceberg-to-clickhouse.py --refresh
```

## Hasil pengujian manual

Praktikum menggunakan tujuh transaksi lama dan tiga transaksi uji awal. Setelah itu, satu event baru, `LAB004` senilai Rp50.000, dikirim melalui Kafka.

| Tahap | Baris Iceberg | Baris ClickHouse | Total nominal ClickHouse |
| --- | ---: | ---: | ---: |
| Sesudah pemuatan pertama | 10 | 10 | Rp3.250.000 |
| LAB004 masuk, sebelum refresh kedua | 11 | 10 | Rp3.250.000 |
| Sesudah refresh kedua | 11 | 11 | Rp3.300.000 |

Keluaran akhir menunjukkan **11 ID unik**, tanpa ID ganda, nominal negatif, kategori NULL, atau metode pembayaran NULL. Median waktu kueri kategori adalah **8 ms** pada 10 transaksi lokal. Lima pengukuran setelah pemanasan adalah 10, 8, 14, 4, dan 7 ms. Pada instalasi baru, hasil mengikuti transaksi yang dikirim.
