from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType

# Skema event JSON (harus sama dengan isi file di data/event)
skema = (StructType()
         .add("id_sesi", StringType())
         .add("waktu", TimestampType())
         .add("channel", StringType())
         .add("negara", StringType())
         .add("revenue", DoubleType()))

spark = (SparkSession.builder.appName("UAS-05-Streaming")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.session.timeZone", "UTC")   # jam Pasifik di event disimpan apa adanya
         .getOrCreate())

# 1. Baca aliran dari topic Kafka "sesi"
mentah = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", "sesi")
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 20000)   # maks 20 ribu event per batch
          .load())
event = (mentah.select(F.from_json(F.col("value").cast("string"), skema).alias("e"))
               .select("e.*"))

# 2. Agregasi jendela waktu: per 1 jam per channel.
#    Watermark 2 jam = event yang terlambat lebih dari 2 jam diabaikan.
per_jam = (event.withWatermark("waktu", "2 hours")
           .groupBy(F.window("waktu", "1 hour"), "channel")
           .agg(F.count("*").alias("jumlah_sesi"),
                F.sum(F.when(F.col("revenue") > 0, 1).otherwise(0))
                 .cast("long").alias("jumlah_transaksi"),
                F.round(F.sum("revenue"), 2).alias("total_revenue"))
           .select("channel", F.col("window.start").alias("waktu_mulai"),
                   "jumlah_sesi", "jumlah_transaksi", "total_revenue"))

# 3. Setiap batch ditulis ke Cassandra (kunci sama -> ditimpa, tidak dobel)
def simpan(batch_df, batch_id):
    print(f"Batch {batch_id}: {batch_df.count()} baris ringkasan ditulis ke Cassandra",
          flush=True)
    (batch_df.write.format("org.apache.spark.sql.cassandra").mode("append")
        .options(keyspace="uas", table="ringkasan_per_jam").save())

kueri = (per_jam.writeStream.outputMode("update")
         .foreachBatch(simpan)
         .option("checkpointLocation",
                 "hdfs://namenode:8020/user/hadoop/checkpoint/streaming_sesi")
         .trigger(processingTime="10 seconds")
         .start())
kueri.awaitTermination()