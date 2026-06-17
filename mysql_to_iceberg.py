# 執行指令 (--driver-memory 必須在指令列設定，寫在程式碼裡的 config 無效)：
# 首次使用前請先執行 setup_jars.ps1，之後 jar 已掛載進容器，不需 --packages
# docker exec -it spark /opt/spark/bin/spark-submit --master local[4] --driver-memory 14g /app/mysql_to_iceberg.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# ==========================================
# 階段 1：建立 Spark 廚房，同時掛載 Iceberg 與 MySQL 驅動裝備
# ==========================================
spark = SparkSession.builder \
    .appName("MySQL_to_Iceberg_50M") \
    .config("spark.sql.shuffle.partitions", "200") \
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
# 階段 2：直接從 MySQL 平行拉取巨量資料
# ==========================================
print("⏳ 正在連線 MySQL 並準備平行讀取資料...")

# 【請確認】如果你的 MySQL 不是以 mysql-primary 跑在同一個 Docker Network，
# 若是跑在本機(Host)，請將主機名改為 host.docker.internal
mysql_url = "jdbc:mysql://192.168.232.138:30100/financialdata"
mysql_user = "root"      # 請填入你的 MySQL 帳號
mysql_password = "123456"  # 請填入你的 MySQL 密碼

# 平行切割讀取 (Partitioning Read)
# 如果不設定這些，Spark 只會用 1 個 Task (單執行緒) 去拉 5000 萬筆，會非常非常慢。
# 設定 partitionColumn 後，Spark 會開啟 100 個平行連線同時去 MySQL 搬磚！
df = spark.read \
    .format("jdbc") \
    .option("url", mysql_url) \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .option("dbtable", "TaiwanStockPrice") \
    .option("user", "root") \
    .option("password", "123456") \
    .option("fetchsize", "2000") \
    .option("useCursorFetch", "true") \
    .option("partitionColumn", "Date") \
    .option("lowerBound", "2014-01-01") \
    .option("upperBound", "2027-01-01") \
    .option("numPartitions", "52") \
    .load()

# ==========================================
# 🌟 階段 2.5：資料清洗與型態轉型 (本次修改的最核心！)
# ==========================================
print("⏳ 正在記憶體中清洗資料：將浮點數強制轉換為精準的 DECIMAL(10,2) ...")

# 解決 14.9700000... 尾數問題的關鍵！在存入 Iceberg 前把二進位誤差洗掉
clean_df = df \
    .withColumn("Open", col("Open").cast("decimal(10,2)")) \
    .withColumn("Max", col("Max").cast("decimal(10,2)")) \
    .withColumn("Min", col("Min").cast("decimal(10,2)")) \
    .withColumn("Close", col("Close").cast("decimal(10,2)")) \
    .withColumn("Change", col("Change").cast("decimal(10,2)"))

# ==========================================
# 階段 3：按 Date 重新分區後寫入 Iceberg
# ==========================================
print("⏳ 開始將巨量資料寫入 Iceberg (S3) ... 這可能需要一些時間 ...")

table_name = "example.finance.taiwanstockprice"

# repartition(col("Date")) 把同一天的資料集中到同一個 partition，
# 讓每個 Iceberg writer task 一次只需要開一個日期的寫入器，避免 OOM。
sorted_df = clean_df \
    .repartition(col("Date")) \
    .sortWithinPartitions("Date", "StockID")

spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# 不再需要 fanout，因為資料已按 Date 分好區
sorted_df.writeTo(table_name) \
    .tableProperty("write.parquet.row-group-size-bytes", "33554432") \
    .partitionedBy("Date") \
    .createOrReplace()

print("🎉 巨量數據轉移與清洗完美結束！")