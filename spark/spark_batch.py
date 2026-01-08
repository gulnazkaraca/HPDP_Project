from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, round

# 1. Spark Session Başlat (Hive Metastore bağlantısı ile)
print("Spark Session baslatiliyor...")
spark = SparkSession.builder \
    .appName("TwitterBatchAnalysis") \
    .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
    .config("hive.metastore.uris", "thrift://hive-metastore:9083") \
    .enableHiveSupport() \
    .getOrCreate()

# 2. Hive Tablosundan Veriyi Oku
# (Bu tabloyu önceki adımlarda oluşturmuştuk ve HDFS'teki /project/raw dizinine bakıyor)
print("Hive tablosundan veri okunuyor: tweets_raw_csv")
try:
    df = spark.sql("SELECT * FROM tweets_raw_csv")

    # Veri gelip gelmediğini kontrol et
    if df.count() == 0:
        print("UYARI: Tablo boş görünüyor! Lütfen verinin HDFS'e yüklendiğinden emin olun.")
    else:
        print(f"Toplam {df.count()} satır veri okundu.")

    # 3. Analiz (Aggregation) İşlemleri
    print("Analiz yapiliyor (Havayolu bazinda sentiment sayilari)...")
    result_df = df.groupBy("airline").agg(
        count("*").alias("total_tweets"),
        count(when(col("airline_sentiment") == "positive", True)).alias("positive_count"),
        count(when(col("airline_sentiment") == "negative", True)).alias("negative_count"),
        count(when(col("airline_sentiment") == "neutral", True)).alias("neutral_count")
    )

    # 4. Negative Ratio Hesaplama
    final_df = result_df.withColumn(
        "negative_ratio", 
        round(col("negative_count") / col("total_tweets"), 4)
    )

    # Konsola bir önizleme bas
    print("Sonuc Onizlemesi:")
    final_df.show()

    # 5. Sonucu HDFS'e Parquet Olarak Yaz
    # 'batch_airline_sentiment' tablosunun baktığı yer: /project/batch_results_parquet/
    output_path = "hdfs://namenode:9000/project/batch_results_parquet/"
    print(f"Sonuclar HDFS'e yaziliyor: {output_path}")

    final_df.write.mode("overwrite").parquet(output_path)

    print("Batch Processing basariyla tamamlandi!")

except Exception as e:
    print(f"BİR HATA OLUŞTU: {e}")

finally:
    spark.stop()
