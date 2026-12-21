from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("cek_lake").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("data/lake/transaksi")
print("total baris:", df.count())
df.groupBy("trx_type").count().show()



btc = spark.read.parquet("data/lake/harga_btc")
print("total baris btc:", btc.count())
print("server_time unik:", btc.select("server_time").distinct().count())
btc.orderBy("price_time", ascending=False).show(5)

spark.stop()