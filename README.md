# Google Analytics Customer Revenue Prediction – Big Data Analytics

## Deskripsi Proyek

Proyek ini merupakan implementasi Big Data Analytics menggunakan dataset **Google Analytics Customer Revenue Prediction** dari Kaggle. Proyek bertujuan untuk mengolah dan menganalisis data aktivitas pengunjung website guna memperoleh informasi mengenai pola transaksi dan pendapatan berdasarkan perilaku pengunjung.

Pengolahan data dilakukan menggunakan ekosistem Big Data yang mengintegrasikan Apache Hadoop, Apache Spark, Apache Kafka, dan Apache Cassandra. Integrasi tersebut digunakan untuk mendukung pemrosesan data secara batch maupun streaming.

## Tujuan Proyek

1. Menganalisis tren pendapatan berdasarkan periode bulanan.
2. Mengidentifikasi performa setiap channel berdasarkan jumlah sesi, transaksi, dan pendapatan.
3. Menganalisis distribusi pengunjung dan pendapatan berdasarkan negara.
4. Membandingkan kontribusi pengunjung baru dan pengunjung yang kembali terhadap pendapatan.

## Dataset

Dataset yang digunakan adalah **Google Analytics Customer Revenue Prediction** yang diperoleh dari Kaggle.

- **Nama file:** `train.csv`
- **Jumlah data:** 903.653 baris
- **Jumlah kolom:** 12
- **Periode data:** Agustus 2016 – Juli 2017

Dataset berisi informasi aktivitas pengunjung website, seperti channel akuisisi, negara, waktu kunjungan, jumlah kunjungan, dan pendapatan transaksi.

## Teknologi yang Digunakan

| Teknologi | Kegunaan |
|---|---|
| Docker Compose | Mengelola dan menjalankan seluruh layanan dalam container |
| Apache Hadoop (HDFS) | Penyimpanan data terdistribusi |
| Hadoop MapReduce | Pemrosesan awal dan agregasi data |
| Apache Spark | Pembersihan, transformasi, dan analisis data |
| Apache Kafka | Menyalurkan data event ke proses streaming |
| Apache Cassandra | Menyimpan hasil analisis dan agregasi streaming |
| Python | Bahasa pemrograman untuk pengolahan data |
| Jupyter Notebook | Visualisasi hasil analisis |

## Arsitektur Sistem

Sistem dibangun dengan mengintegrasikan beberapa komponen Big Data. Data mentah disimpan pada HDFS, kemudian diproses menggunakan MapReduce dan Apache Spark. Hasil analisis batch disimpan ke Cassandra.

Selain itu, data sesi diubah menjadi event berformat JSONL, kemudian dikirimkan ke Apache Kafka. Apache Spark Structured Streaming membaca event dari Kafka, melakukan agregasi berdasarkan channel dan jendela waktu satu jam, lalu menyimpan hasilnya ke Cassandra.

## Alur Pengerjaan

1. **Persiapan lingkungan:** Menjalankan layanan Hadoop, Spark, Cassandra, dan Kafka menggunakan Docker Compose.
2. **Penyimpanan data:** Mengunggah dataset `train.csv` ke HDFS pada direktori `/user/hadoop/raw/`.
3. **Pemrosesan MapReduce:** Melakukan pemrosesan awal dan agregasi jumlah sesi berdasarkan channel.
4. **Pembersihan data:** Menggunakan Spark melalui `01_bersihkan.py` untuk membersihkan dan menyiapkan data.
5. **Analisis data:** Menggunakan `02_analisis.py` untuk menjawab empat pertanyaan bisnis.
6. **Integrasi Cassandra:** Menyimpan hasil analisis batch ke tabel Cassandra melalui `03_ke_cassandra.py`.
7. **Pembuatan event:** Mengubah data sesi menjadi file JSONL menggunakan `04_buat_event.py`.
8. **Pengiriman event ke Kafka:** Mengirimkan data event dari HDFS ke topic Kafka `sesi` menggunakan `06_kirim_kafka.py`.
9. **Pemrosesan streaming:** Menggunakan `05_streaming.py` untuk membaca event dari Kafka, melakukan agregasi per jam, dan menyimpan hasilnya ke Cassandra.
10. **Visualisasi:** Menggunakan Jupyter Notebook untuk menyajikan hasil analisis dalam bentuk visualisasi.

## Struktur Direktori

```text
google-analytics-customer/
│
├── data/
│   └── train.csv
│
├── jobs/
│   ├── 01_bersihkan.py
│   ├── 02_analisis.py
│   ├── 03_ke_cassandra.py
│   ├── 04_buat_event.py
│   ├── 05_streaming.py
│   └── 06_kirim_kafka.py
│
├── docker-compose.yml
├── config
├── visualisasi.ipynb
└── README.md
```

*Catatan: Struktur di atas menggambarkan komponen utama proyek. File atau direktori lain dapat ditambahkan sesuai kebutuhan repository.*

## Cara Menjalankan Proyek

### 1. Persiapan

Pastikan perangkat telah memiliki:
- Docker Desktop
- WSL 2 dengan Ubuntu
- Git

Clone repository:

```bash
git clone https://github.com/fherenillaa/google-analytics-customer.git
```

Masuk ke direktori proyek:

```bash
cd google-analytics-customer
```

### 2. Menjalankan Layanan

Jalankan seluruh layanan menggunakan Docker Compose:

```bash
docker compose up -d
```

Periksa status container:

```bash
docker compose ps
```

### 3. Menjalankan Pemrosesan Data

Jalankan setiap script Spark menggunakan `spark-submit` dari container `spark-master`.

Contoh menjalankan proses pembersihan:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/jobs/01_bersihkan.py
```

Untuk script yang membutuhkan konektor Cassandra atau Kafka, sertakan konfigurasi Ivy dan package yang sesuai.

Contoh menjalankan integrasi Cassandra:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  /opt/jobs/03_ke_cassandra.py
```

### 4. Mengakses Antarmuka Layanan

| Layanan | URL |
|---|---|
| Hadoop NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| YARN ResourceManager | http://localhost:8088 |

### 5. Menghentikan Layanan

Untuk menghentikan seluruh container tanpa menghapus data:

```bash
docker compose stop
```

Untuk menjalankannya kembali:

```bash
docker compose start
```

**Catatan:** Hindari `docker compose down -v` apabila masih ingin mempertahankan data pada persistent volume.

## Hasil Analisis

Analisis dilakukan untuk menjawab empat pertanyaan bisnis:

1. **Tren pendapatan bulanan:** Mengidentifikasi perubahan pendapatan dari bulan ke bulan.
2. **Performa channel:** Membandingkan jumlah sesi, transaksi, pendapatan, conversion rate, dan kontribusi pendapatan setiap channel.
3. **Distribusi pengunjung berdasarkan negara:** Mengidentifikasi negara dengan jumlah pengunjung dan kontribusi pendapatan tertinggi.
4. **Pengunjung baru dan pengunjung kembali:** Membandingkan jumlah pengunjung serta kontribusi pendapatan berdasarkan frekuensi kunjungan.

## Hasil Implementasi Big Data

Proyek ini mengimplementasikan dua pendekatan pemrosesan data:

- **Batch Processing:** HDFS digunakan untuk menyimpan dataset, sedangkan MapReduce dan Spark digunakan untuk pemrosesan serta analisis data. Hasil analisis kemudian disimpan ke Cassandra.
- **Stream Processing:** Data sesi yang telah dibentuk menjadi event dikirimkan ke Kafka dan diproses menggunakan Spark Structured Streaming. Hasil agregasi streaming disimpan ke Cassandra.

Dengan integrasi tersebut, proyek menunjukkan penerapan ekosistem Big Data untuk mengolah dataset berukuran besar sekaligus memproses data event melalui pipeline streaming.

## Pengembang

Proyek ini dibuat sebagai bagian dari tugas akhir mata kuliah **Analisis Big Data**.

1. Fardaniyah Hazhiratul Dzauq
2. Fherenilla Anandianus
3. Ismatul Izza

Repository: https://github.com/fherenillaa/google-analytics-customer
