from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = SparkSession.builder.appName("UAS-01-Pembersihan").getOrCreate()

# 1. BACA DATA MENTAH
# Semua kolom dibaca sebagai teks dulu (inferSchema dimatikan supaya cepat
# dan supaya fullVisitorId tidak berubah jadi angka).
# escape='"' wajib: kolom JSON di file ini berisi tanda kutip yang ditulis "".
mentah = (spark.read
          .option("header", True)
          .option("quote", '"')
          .option("escape", '"')
          .csv(f"{HDFS}/raw/train.csv"))
print("Nama kolom:", mentah.columns)
n_mentah = mentah.count()
print("Jumlah baris mentah:", n_mentah)

# 2. BUANG DUPLIKAT (baris yang sama persis)
tanpa_dup = mentah.dropDuplicates()
n_tanpa_dup = tanpa_dup.count()
print("Duplikat dibuang:", n_mentah - n_tanpa_dup)

# 3. AMBIL ISI KOLOM JSON
# device, geoNetwork, totals, trafficSource berisi JSON.
# get_json_object mengambil satu nilai dari dalam JSON.
j = F.get_json_object
data = tanpa_dup.select(
    F.col("fullVisitorId"),
    F.col("sessionId"),
    F.col("channelGrouping").alias("channel"),
    F.to_date("date", "yyyyMMdd").alias("tanggal"),
    F.col("visitNumber").cast("int").alias("visit_number"),
    j("device", "$.deviceCategory").alias("perangkat"),
    j("device", "$.browser").alias("browser"),
    j("geoNetwork", "$.country").alias("negara"),
    j("geoNetwork", "$.continent").alias("benua"),
    j("trafficSource", "$.source").alias("sumber_traffic"),
    j("totals", "$.pageviews").cast("int").alias("pageviews"),
    j("totals", "$.transactionRevenue").cast("double").alias("revenue_mikro"),
)

# 4. PERBAIKI NILAI KOSONG DAN TIPE DATA
# Revenue kosong = sesi tanpa pembelian, jadi diisi 0 (BUKAN dibuang).
# Satuan revenue adalah mikro-dolar, jadi dibagi 1.000.000 supaya jadi USD.
data = (data
    .withColumn("revenue", F.coalesce("revenue_mikro", F.lit(0.0)) / 1000000)
    .drop("revenue_mikro")
    .withColumn("pageviews", F.coalesce("pageviews", F.lit(0)))
    .withColumn("is_transaksi", (F.col("revenue") > 0).cast("int"))
    .withColumn("bulan", F.date_format("tanggal", "yyyy-MM"))
    .withColumn("negara", F.when(F.col("negara").isin("(not set)", ""), None)
                           .otherwise(F.col("negara"))))

# 5. BUANG DATA TIDAK WAJAR
n_sebelum = data.count()
data = data.filter(F.col("tanggal").isNotNull()
                   & F.col("fullVisitorId").isNotNull()
                   & (F.col("revenue") >= 0)
                   & (F.col("visit_number") >= 1))
data.cache()
n_bersih = data.count()
print("Baris tidak wajar dibuang:", n_sebelum - n_bersih)

# 6. RINGKASAN UNTUK LAPORAN
print("Jumlah baris bersih:", n_bersih)
print("sessionId unik:", data.select("sessionId").distinct().count())
print("Negara kosong/(not set):", data.filter(F.col("negara").isNull()).count())
data.agg(F.min("tanggal").alias("tgl_awal"),
         F.max("tanggal").alias("tgl_akhir"),
         F.countDistinct("fullVisitorId").alias("pengunjung_unik"),
         F.sum("is_transaksi").alias("sesi_transaksi"),
         F.round(F.sum("revenue"), 2).alias("total_revenue_usd")).show(truncate=False)
data.groupBy("channel").count().orderBy("channel").show()
data.printSchema()

# 7. SIMPAN SEBAGAI PARQUET DI HDFS
data.write.mode("overwrite").parquet(f"{HDFS}/clean/sesi_bersih")
print("SELESAI: data bersih tersimpan di /user/hadoop/clean/sesi_bersih")
spark.stop()