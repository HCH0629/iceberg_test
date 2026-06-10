import re
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType, DateType,
                               LongType, DoubleType)

# ==========================================
# 階段 1：建立 Spark 廚房 (與 insert_iceberg.py 完全相同)
# ==========================================
spark = SparkSession.builder \
    .appName("Iceberg_Bulk_Insert_From_SQL") \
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
# 階段 2：解析 test.sql 檔案，轉換為 Python 資料
# ==========================================
print("⏳ 正在讀取並解析 test.sql 檔案...")

sql_file_path = "/app/test.sql"
raw_data = []

# 使用正規表示式，精準抓出 VALUES (...) 裡面的每一筆資料
with open(sql_file_path, 'r', encoding='utf-8') as f:
    content = f.read()
    # 找到 VALUES 後的所有 (...) 內容
    matches = re.findall(r"\(([^)]+)\)", content)
    
    for match in matches:
        # 清理並分割欄位
        fields = [field.strip().strip("'") for field in match.split(',')]
        
        # 將字串轉換為正確的 Python 型別
        try:
            row = (
                datetime.strptime(fields[0], '%Y-%m-%d').date(),
                str(fields[1]),
                int(fields[2]),
                int(fields[3]),
                int(fields[4]),
                float(fields[5]),
                float(fields[6]),
                float(fields[7]),
                float(fields[8]),
                float(fields[9])
            )
            raw_data.append(row)
        except (ValueError, IndexError) as e:
            print(f"⚠️ 警告：跳過一筆格式錯誤的資料 -> {fields}, 錯誤: {e}")

print(f"✅ 解析完成！從 test.sql 中成功讀取 {len(raw_data)} 筆資料。")

# ==========================================
# 階段 3：建立 DataFrame 並寫入 Iceberg
# ==========================================
# 這裡的 Schema 必須與 insert_iceberg.py 完全一致
schema = StructType([
    StructField("Date", DateType(), True), StructField("StockID", StringType(), True),
    StructField("TradeVolume", LongType(), True), StructField("Transaction", LongType(), True),
    StructField("TradeValue", LongType(), True), StructField("Open", DoubleType(), True),
    StructField("Max", DoubleType(), True), StructField("Min", DoubleType(), True),
    StructField("Close", DoubleType(), True), StructField("Change", DoubleType(), True)
])

df = spark.createDataFrame(raw_data, schema=schema)

print("⏳ 開始將大量資料寫入 Iceberg...")
table_name = "example.finance.taiwan_stock_price"

# 使用 append() 將這批資料「附加」到現有表中
# 如果你希望每次都「清空並覆蓋」，請改用 .createOrReplace()
df.writeTo(table_name).append()

print(f"🎉 大量寫入完成！總共 {df.count()} 筆資料已成功附加到 {table_name}。")
spark.stop()
