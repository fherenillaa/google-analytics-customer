from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = SparkSession.builder.appName("UAS-02-Analisis").getOrCreate()

# Baca data bersih hasil Tahap 3 (Parquet di HDFS)
sesi = spark.read.parquet(f"{HDFS}/clean/sesi_bersih")
sesi.cache()
total_revenue_semua = sesi.agg(F.sum("revenue")).first()[0]

def simpan(df, nama):
    # Parquet = hasil resmi di HDFS (syarat pedoman)
    df.write.mode("overwrite").parquet(f"{HDFS}/output/{nama}")
    # CSV kecil = untuk membuat grafik nanti
    (df.coalesce(1).write.mode("overwrite").option("header", True)
       .csv(f"{HDFS}/output/csv/{nama}"))

# ===== Q1: Tren pendapatan per bulan (DataFrame API) =====
# Agustus 2017 hanya 1 hari (2017-08-01), jadi dibuang agar grafik tidak menyesatkan.
q1 = (sesi.filter(F.col("tanggal") < "2017-08-01")
      .groupBy("bulan")
      .agg(F.count("*").alias("jumlah_sesi"),
           F.sum("is_transaksi").alias("jumlah_transaksi"),
           F.round(F.sum("revenue"), 2).alias("total_revenue"))
      .withColumn("konversi_persen",
                  F.round(100 * F.col("jumlah_transaksi") / F.col("jumlah_sesi"), 2))
      .orderBy("bulan"))
print("=== Q1: Pendapatan per bulan ===")
q1.show(20, truncate=False)
simpan(q1, "q1_revenue_per_bulan")

# ===== Q2: Channel traffic (DataFrame API) =====
# Selain total, dihitung konversi dan revenue per sesi supaya adil
# (channel besar belum tentu efektif).
q2 = (sesi.groupBy("channel")
      .agg(F.count("*").alias("jumlah_sesi"),
           F.sum("is_transaksi").alias("jumlah_transaksi"),
           F.sum("revenue").alias("total_revenue"))
      .withColumn("konversi_persen",
                  F.round(100 * F.col("jumlah_transaksi") / F.col("jumlah_sesi"), 2))
      .withColumn("revenue_per_sesi",
                  F.round(F.col("total_revenue") / F.col("jumlah_sesi"), 2))
      .withColumn("porsi_revenue_persen",
                  F.round(100 * F.col("total_revenue") / F.lit(total_revenue_semua), 2))
      .withColumn("total_revenue", F.round("total_revenue", 2))
      .orderBy(F.desc("total_revenue")))
print("=== Q2: Per channel ===")
q2.show(truncate=False)
simpan(q2, "q2_per_channel")

# ===== Q3: Negara (DataFrame API) =====
# Pengunjung = fullVisitorId unik (bukan jumlah baris/sesi).
# Negara null ((not set)) dikecualikan.
q3 = (sesi.filter(F.col("negara").isNotNull())
      .groupBy("negara")
      .agg(F.countDistinct("fullVisitorId").alias("jumlah_pengunjung"),
           F.count("*").alias("jumlah_sesi"),
           F.sum("is_transaksi").alias("jumlah_transaksi"),
           F.sum("revenue").alias("total_revenue"))
      .withColumn("revenue_per_pengunjung",
                  F.round(F.col("total_revenue") / F.col("jumlah_pengunjung"), 2))
      .withColumn("porsi_revenue_persen",
                  F.round(100 * F.col("total_revenue") / F.lit(total_revenue_semua), 2))
      .withColumn("total_revenue", F.round("total_revenue", 2)))
print("=== Q3a: 10 negara dengan pengunjung terbanyak ===")
q3.orderBy(F.desc("jumlah_pengunjung")).show(10, truncate=False)
print("=== Q3b: 10 negara dengan revenue tertinggi ===")
q3.orderBy(F.desc("total_revenue")).show(10, truncate=False)
simpan(q3, "q3_per_negara")

# ===== Q4: Pengunjung sekali vs berulang (Spark SQL) =====
# Definisi: pengunjung "berulang" jika visit_number tertingginya > 1.
# Langkah 1 (CTE): ringkas data per pengunjung.
# Langkah 2: bandingkan kelompok "Sekali" dan "Berulang".
sesi.createOrReplaceTempView("sesi")
q4 = spark.sql("""
    WITH per_pengunjung AS (
        SELECT fullVisitorId,
               MAX(visit_number)  AS kunjungan_maks,
               COUNT(*)           AS jumlah_sesi,
               SUM(is_transaksi)  AS jumlah_transaksi,
               SUM(revenue)       AS revenue
        FROM sesi
        GROUP BY fullVisitorId
    )
    SELECT CASE WHEN kunjungan_maks > 1 THEN 'Berulang' ELSE 'Sekali' END AS tipe_pengunjung,
           COUNT(*)                                   AS jumlah_pengunjung,
           ROUND(SUM(revenue), 2)                     AS total_revenue,
           ROUND(AVG(jumlah_transaksi), 4)            AS rata_transaksi_per_pengunjung,
           ROUND(SUM(revenue) / COUNT(*), 2)          AS revenue_per_pengunjung,
           ROUND(100 * SUM(CASE WHEN jumlah_transaksi > 0 THEN 1 ELSE 0 END) / COUNT(*), 2)
                                                      AS persen_pengunjung_membeli
    FROM per_pengunjung
    GROUP BY 1
    ORDER BY 1
""")
print("=== Q4: Pengunjung sekali vs berulang (Spark SQL) ===")
q4.show(truncate=False)
simpan(q4, "q4_sekali_vs_berulang")

print("SELESAI: semua hasil tersimpan di /user/hadoop/output")
spark.stop()