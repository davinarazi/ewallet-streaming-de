from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("cek_lake").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("data/lake/transaksi")
print("total baris:", df.count())
df.groupBy("trx_type").count().show()

spark.stop()