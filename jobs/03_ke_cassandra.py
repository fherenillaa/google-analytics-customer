from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = (SparkSession.builder.appName("UAS-03-Ke-Cassandra")
         .config("spark.cassandra.connection.host", "cassandra")
         .getOrCreate())

sesi = spark.read.parquet(f"{HDFS}/clean/sesi_bersih")

# Ringkasan per channel per bulan (Agustus 2017 dibuang: hanya 1 hari)
ringkas = (sesi.filter(F.col("tanggal") < "2017-08-01")
           .groupBy("channel", "bulan")
           .agg(F.count("*").alias("jumlah_sesi"),
                F.sum("is_transaksi").cast("long").alias("jumlah_transaksi"),
                F.round(F.sum("revenue"), 2).alias("total_revenue")))
print("Jumlah baris yang dikirim ke Cassandra:", ringkas.count())

# Tulis ke Cassandra. Kunci (channel, bulan) sama -> baris ditimpa, tidak dobel.
(ringkas.write.format("org.apache.spark.sql.cassandra")
    .mode("append")
    .options(keyspace="uas", table="revenue_bulanan_per_channel")
    .save())
print("SELESAI: data tersimpan di Cassandra uas.revenue_bulanan_per_channel")
spark.stop()
