# docker exec -it spark /opt/spark/bin/spark-submit /app/insert_iceberg.py
# 執行指令範例 (請注意加入了 Iceberg 相關套件以解決 Cannot find catalog plugin class 錯誤)：
# docker exec -it spark /opt/spark/bin/spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2 /app/insert_iceberg.py


from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DateType, LongType, DoubleType
from datetime import datetime

# ==========================================
# 階段 1：建立 Spark 廚房，並掛上 Iceberg 裝備
# ==========================================
# 這裡的設定非常重要，就跟你設定 Trino Catalog 一樣
# 必須讓 Spark 知道要去哪裡找 Iceberg 和 S3

spark = SparkSession.builder \
    .appName("Iceberg_Insert_Test") \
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

# ==========================================
# 階段 2：準備食材 (把你的原始資料變成 DataFrame 'df')
# ==========================================
# 這是你剛才那幾筆資料的 Python 陣列寫法
raw_data = [
    (datetime.strptime('2026-06-01', '%Y-%m-%d').date(), '00400A', 59165872, 8756, 886604300, 14.93, 15.11, 14.85, 14.95, 0.12),
    (datetime.strptime('2026-06-01', '%Y-%m-%d').date(), '00401A', 5925398, 1141, 81774248, 13.77, 13.89, 13.73, 13.74, 0.07),
    (datetime.strptime('2026-06-01', '%Y-%m-%d').date(), '031229', 600000, 4, 510000, 0.85, 0.85, 0.85, 0.85, 0.07)
]

# 嚴格定義這張表的 Schema (對齊你 Iceberg 的型態)
schema = StructType([
    StructField("Date", DateType(), True),
    StructField("StockID", StringType(), True),
    StructField("TradeVolume", LongType(), True),
    StructField("Transaction", LongType(), True),
    StructField("TradeValue", LongType(), True),
    StructField("Open", DoubleType(), True),
    StructField("Max", DoubleType(), True),
    StructField("Min", DoubleType(), True),
    StructField("Close", DoubleType(), True),
    StructField("Change", DoubleType(), True)
])

# 創造出我們一直在討論的那個 'df'！
df = spark.createDataFrame(raw_data, schema=schema)

print("✅ DataFrame (df) 建立成功，資料長這樣：")
df.show()

# ==========================================
# 階段 3：排序並寫入 Iceberg
# ==========================================
print("⏳ 開始排序並寫入 Iceberg...")

# 確保寫入前先排好隊，防 OOM 也防小檔案災難
sorted_df = df.sortWithinPartitions("StockID", "Date")

# 建立 Namespace (資料庫) 避免報錯
spark.sql("CREATE NAMESPACE IF NOT EXISTS example.finance")

table_name = "example.finance.taiwanstockprice" # 最佳實踐：表名全小寫

# 【清理戰場】強制刪除舊資料表，避免 Iceberg 繼承到舊的 Partition (分區) 設定導致大小寫衝突
spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# 建立新表
sorted_df.writeTo(table_name).createOrReplace()

print("🎉 寫入完成！你可以去 DBeaver 用 Trino 查資料了。")

# 關閉廚房
spark.stop()