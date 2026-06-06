import threading
from trino.dbapi import connect

def run_insert(thread_id):
    try:
        conn = connect(host="localhost", port=8080, user="admin", catalog="example", schema="db")
        cur = conn.cursor()
        # 插入一筆資料，包含線程 ID 方便辨識
        cur.execute(f"INSERT INTO tb_users (id, full_name, ts) VALUES ({thread_id}, 'thread_{thread_id}', current_timestamp)")
        print(f"線程 {thread_id}: 寫入成功")
    except Exception as e:
        print(f"線程 {thread_id}: 發生衝突！錯誤：{str(e)}...")

# 啟動 10 個併發寫入
threads = []
for i in range(3):
    t = threading.Thread(target=run_insert, args=(i+100,)) # id 從 100 開始
    threads.append(t)
    t.start()

for t in threads:
    t.join()