# 執行指令範例 (請注意加入了 mysql-connector-java 套件以解決 ClassNotFoundException)：
# docker exec -it spark /opt/spark/bin/spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2,mysql:mysql-connector-java:8.0.33 /app/mysql_to_iceberg.py

from pyspark.sql import SparkSession

# ==========================================
# 階段 1：建立 Spark 廚房，同時掛載 Iceberg 與 MySQL 驅動裝備
# ==========================================
spark = SparkSession.builder \
    .appName("MySQL_to_Iceberg_50M") \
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
# 階段 2：直接從 MySQL 平行拉取 5000 萬筆資料
# ==========================================
print("⏳ 正在連線 MySQL 並準備平行讀取資料...")

# 【請確認】如果你的 MySQL 不是以 mysql-primary 跑在同一個 Docker Network，
# 若是跑在本機(Host)，請將主機名改為 host.docker.internal
mysql_url = "jdbc:mysql://192.168.232.138:30100/financialdata"
mysql_user = "root"      # 請填入你的 MySQL 帳號
mysql_password = "123456"  # 請填入你的 MySQL 密碼

# 🌟 5000萬筆資料的救星：平行切割讀取 (Partitioning Read)
# 如果不設定這些，Spark 只會用 1 個 Task (單執行緒) 去拉 5000 萬筆，會非常非常慢。
# 設定 partitionColumn 後，Spark 會開啟 100 個平行連線同時去 MySQL 搬磚！
df = spark.read \
    .format("jdbc") \
    .option("url", mysql_url) \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .option("dbtable", "TaiwanStockPrice") \
    .option("user", "root") \
    .option("password", "123456") \
    .option("fetchsize", "10000") \
    .option("useCursorFetch", "true") \
    .option("partitionColumn", "Date") \
    .option("lowerBound", "2014-06-01") \
    .option("upperBound", "2026-06-30") \
    .option("numPartitions", "250") \
    .load() 

    # .filter("Date >= '2026-01-01' AND Date <= '2026-01-02'") # 👈 這裡才是真正負責「過濾資料」的地方！

# ==========================================
# 階段 3：分區排序並寫入 Iceberg
# ==========================================
print("⏳ 開始將巨量資料寫入 Iceberg (S3) ... 這可能需要一些時間 ...")

table_name = "example.finance.taiwanstockprice"

# 寫入前先排好隊，防 OOM 也能大幅減少小檔案 (Small Files Problem) 的產生，提升未來 Trino 查詢速度
sorted_df = df.sortWithinPartitions("StockID", "Date")

# 【清理戰場】強制刪除舊資料表，避免 Iceberg 繼承到舊的 Partition (分區) 設定導致大小寫衝突
spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# 建立新表
sorted_df.writeTo(table_name).createOrReplace()


# # 將 MySQL 撈出來的資料直接寫入 Iceberg 表
# sorted_df.writeTo(table_name).append()

print("🎉 5000 萬筆大數據轉移完美結束！")

spark.stop()