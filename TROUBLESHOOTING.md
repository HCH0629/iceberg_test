# Spark + Iceberg on Docker 踩坑紀錄

---

## 問題一：每次執行 spark-submit 都重新下載套件

**症狀**：執行時看到 Ivy 解析套件的 log，每次都花時間下載。

**原因**：`--packages` 會觸發 Ivy 向 Maven Central 解析並下載 jar。

**解法**：預先下載 jar，掛進容器，移除 `--packages`。

```yaml
# docker-compose.yml
volumes:
  - ./ivy2-cache/jars:/opt/spark/user-jars
entrypoint: ["bash", "-c", "cp -n /opt/spark/user-jars/*.jar /opt/spark/jars/ 2>/dev/null || true && tail -f /dev/null"]
```

放在 `/opt/spark/jars/` 的 jar 會被 Spark 自動加入 classpath，不需要 `--packages`。

---

## 問題二：ClassNotFoundException: com.mysql.cj.jdbc.Driver

**症狀**：
```
java.lang.ClassNotFoundException: com.mysql.cj.jdbc.Driver
```

**原因**：docker-compose.yml 修改了 volume 設定，但容器沒有重建，仍用舊設定跑。

**解法**：
```powershell
docker compose up -d --force-recreate spark
```

> `docker compose restart` 只重啟程序，**不會**重新套用 volume 設定。
> 必須用 `--force-recreate` 重建容器才有效。

**診斷指令**：
```powershell
# 確認 volume 有沒有掛進去
docker exec spark ls /opt/spark/user-jars/

# 確認 jar 有沒有複製進去
docker exec spark ls /opt/spark/jars/ | grep mysql
```

---

## 問題三：OutOfMemoryError: Java heap space（寫入階段）

### 第一種情況：單一 task 的資料量太大

**症狀**：stage 5 某個 task 失敗，heap space 不足。

**原因**：`spark.sql.shuffle.partitions = 50` 太少，每個 partition 包含太多 Date，排序 + Parquet 寫入 buffer 超過 heap。

**解法**：增加 shuffle partitions，讓每個 task 的資料量縮小。

```python
.config("spark.sql.shuffle.partitions", "200")
```

---

### 第二種情況：多個 task 同時搶 heap（更常見）

**症狀**：
```
task 0.0, task 5.0, task 9.0, task 11.0, task 12.0 ... 同時出現
GCLocker too often allocating XXXXX words
OutOfMemoryError: Java heap space
  at Long2IntLinkedOpenHashMap.rehash(...)
```

**原因**：Spark 預設用 `local[*]`，有幾個 CPU 核就開幾個 task 同時跑。8 個 task 同時做 Parquet 寫入，把 14g heap 瓜分成每人 ~1.7g，不夠用。

**解法**：限制並行 task 數量，讓每個 task 分到更多記憶體。

```powershell
spark-submit --master local[4] --driver-memory 14g /app/script.py
```

| 設定 | 意義 |
|------|------|
| `local[*]` | 用全部 CPU 核（預設，危險） |
| `local[4]` | 最多 4 個 task 同時跑 |
| `local[1]` | 完全單執行緒，最省記憶體 |

> `--driver-memory` 無論機器有多少 RAM，都只給 JVM 這麼多 heap。有 20g 空閒也沒用，要明確設定。

---

## 附錄：repartition + sortWithinPartitions 的原理

**為什麼需要兩個一起用？**

- `repartition(col("Date"))` → 同一個 Date 的資料保證在同一個 task，但一個 task 可能有多個 Date（50 個 partition 分攤 3650 個 Date，每個 task 平均 ~73 個）
- `sortWithinPartitions("Date")` → 把 task 內的 Date 排成連續順序，讓 Iceberg writer 可以寫完一個 Date 再開下一個，不需要同時開多個 writer（fanout）

**不做 sort 的後果**：Iceberg 需要同時開 ~73 個 Date 的 writer → 記憶體爆炸（fanout OOM）。

**增加 partition 數的效果**：
```python
repartition(4000, col("Date"))  # partition 數 > unique Date 數
# → 每個 task 只有 1 個 Date → sortWithinPartitions 對 fanout 來說多餘
```
