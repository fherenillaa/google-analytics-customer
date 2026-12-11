from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = (SparkSession.builder.appName("UAS-04-Buat-Event")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())

mentah = (spark.read.option("header", True).option("quote", '"')
          .option("escape", '"').csv(f"{HDFS}/raw/train.csv"))

# 1 sesi = 1 event. Waktu event = visitStartTime (detik sejak 1970) -> format ISO.
event = (mentah.select(
            F.col("sessionId").alias("id_sesi"),
            F.date_format(F.from_utc_timestamp(
                              F.col("visitStartTime").cast("long").cast("timestamp"),
                              "America/Los_Angeles"),
                          "yyyy-MM-dd'T'HH:mm:ss").alias("waktu"),
            F.col("channelGrouping").alias("channel"),
            F.get_json_object("geoNetwork", "$.country").alias("negara"),
            (F.coalesce(F.get_json_object("totals", "$.transactionRevenue").cast("double"),
                        F.lit(0.0)) / 1000000).alias("revenue"))
         .filter(F.col("waktu") < "2016-09-16"))
print("Jumlah event:", event.count())   # syarat pedoman: minimal 100.000

# Dipecah jadi 5 file, urut waktu (file 0 = paling awal), supaya bisa
# dikirim bertahap seperti aliran nyata. Format .json Spark = JSON Lines.
(event.repartitionByRange(5, "waktu").sortWithinPartitions("waktu")
      .write.mode("overwrite").json(f"{HDFS}/event/sesi_jsonl"))
print("SELESAI: event tersimpan di /user/hadoop/event/sesi_jsonl")
spark.stop()
