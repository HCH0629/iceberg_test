# 執行指令範例 (套件已經寫入程式碼內，以後指令只要這樣短短一行就好！)：
# docker exec -it spark /opt/spark/bin/spark-submit /app/mysql_to_iceberg.py
# 執行指令範例 (請注意加入了 mysql-connector-java 套件以解決 ClassNotFoundException)：
# docker exec -it spark /opt/spark/bin/spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2,mysql:mysql-connector-java:8.0.33 /app/mysql_to_iceberg.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col  # 👈 新增：引入 col 函數，用來選擇與操作欄位

# ==========================================
# 階段 1：建立 Spark 廚房，同時掛載 Iceberg 與 MySQL 驅動裝備
# ==========================================
spark = SparkSession.builder \
    .appName("MySQL_to_Iceberg_50M") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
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
    .option("fetchsize", "10000") \
    .option("useCursorFetch", "true") \
    .option("partitionColumn", "Date") \
    .option("lowerBound", "2014-01-01") \
    .option("upperBound", "2027-01-01") \
    .option("numPartitions", "250") \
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
# 階段 3：分區排序並寫入 Iceberg
# ==========================================
print("⏳ 開始將巨量資料寫入 Iceberg (S3) ... 這可能需要一些時間 ...")

table_name = "example.finance.taiwanstockprice"

# 🌟 修正 1 & 2：使用洗乾淨的 clean_df，並且務必把 Date 放在排序的第一順位！
# 這樣 Iceberg 寫完一天就會立刻關閉那一天的寫入器，完美避開 OOM！
# 👇 關鍵修正：移除 repartition 避免 Shuffle 塞爆 /tmp 硬碟，直接做 partition 內排序即可
sorted_df = clean_df.sortWithinPartitions("Date", "StockID")


# 【清理戰場】強制刪除舊資料表，避免 Iceberg 繼承到舊的 Partition (分區) 設定導致大小寫衝突
spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# 🌟 修正 3：寫入排好隊的 sorted_df，並加上 fanout 和 partition 設定
sorted_df.writeTo(table_name) \
    .tableProperty("write.spark.fanout.enabled", "true") \
    .partitionedBy("Date") \
    .createOrReplace()

print("🎉 巨量數據轉移與清洗完美結束！")