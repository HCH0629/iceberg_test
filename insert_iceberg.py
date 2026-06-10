# docker exec -it spark /opt/spark/bin/spark-submit /app/insert_iceberg.py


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

# # 【清理戰場】刪除之前大小寫混雜的舊資料表，避免 Trino 混亂
# spark.sql("DROP TABLE IF EXISTS example.finance.TaiwanStockPrice")

# 直接覆蓋建立新表，這樣每次執行就永遠只會有最新的 3 筆資料 (不會無限疊加)
table_name = "example.finance.taiwan_stock_price" # 最佳實踐：表名全小寫
sorted_df.writeTo(table_name).createOrReplace()

print("🎉 寫入完成！你可以去 DBeaver 用 Trino 查資料了。")

# 關閉廚房
spark.stop()