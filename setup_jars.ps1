# 一次性執行：下載 Spark 所需套件到 ./spark-jars/
# 之後啟動容器會自動掛載，spark-submit 不再需要 --packages

$packages = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.iceberg:iceberg-aws-bundle:1.5.2,mysql:mysql-connector-java:8.0.33"

New-Item -ItemType Directory -Force -Path "spark-jars" | Out-Null
Write-Host "正在下載套件（只需執行一次）..." -ForegroundColor Cyan

docker run --rm `
    -v "${PWD}/spark-jars:/jars" `
    apache/spark:3.5.8-java17-python3 `
    bash -c "echo 'print(42)' > /tmp/noop.py && /opt/spark/bin/spark-submit --master local --packages $packages /tmp/noop.py 2>&1 | grep -E 'Ivy|download|ERROR|error' || true; find /root/.ivy2/cache -name '*.jar' -exec cp -n {} /jars/ \; && echo Done && ls /jars/ | wc -l"

Write-Host "完成！jar 已存在 ./spark-jars/ ，重啟 spark 容器即生效。" -ForegroundColor Green
Write-Host "執行：docker compose restart spark" -ForegroundColor Yellow
