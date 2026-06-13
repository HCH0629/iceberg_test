# 第一次執行的時候要下載相關套件 (我嘗試要直接安裝在 images 裡面但是我實在是不知道要怎麼搞)
# docker exec -it spark /opt/spark/bin/spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 /app/read_iceberg.py

from pyspark.sql import SparkSession

# 建立 Spark 廚房並掛上 Iceberg 與 S3 裝備 (與寫入時完全相同)
spark = SparkSession.builder \
    .appName("Iceberg_Read_Test") \
    .config("spark.sql.catalog.example", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.example.type", "rest") \
    .config("spark.sql.catalog.example.uri", "http://iceberg-rest:8181") \
    .config("spark.sql.catalog.example.io-impl", "org.apache.iceberg.aws.s3.S3FileIO") \
    .config("spark.sql.catalog.example.s3.endpoint", "http://minio:9000") \
    .config("spark.sql.catalog.example.s3.access-key-id", "admin") \
    .config("spark.sql.catalog.example.s3.secret-access-key", "password") \
    .config("spark.sql.catalog.example.client.region", "us-east-1") \
    .config("spark.sql.catalog.example.s3.path-style-access", "true") \
    .getOrCreate()

table_name = "example.finance.taiwanstockprice"

print(f"🔍 正在透過 Spark 讀取 {table_name} 資料表...")

try:
    # 讀取資料表並顯示
    df = spark.table(table_name)
    df.show()
    print(f"✅ 總共讀取到 {df.count()} 筆資料！")
    
except Exception as e:
    print(f"❌ 讀取發生錯誤：{e}")

spark.stop()