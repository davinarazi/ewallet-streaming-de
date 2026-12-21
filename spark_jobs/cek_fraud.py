from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("cek_fraud").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.read.parquet("data/lake/transaksi").createOrReplaceTempView("trx")

spark.sql("""
    SELECT
        user_id,
        DATE_TRUNC('MINUTE', event_time) AS menit,
        COUNT(*) AS jumlah_transfer
    FROM trx
    WHERE trx_type = 'transfer'
    GROUP BY user_id, menit
    ORDER BY jumlah_transfer DESC
    LIMIT 5
""").show()

spark.stop()
