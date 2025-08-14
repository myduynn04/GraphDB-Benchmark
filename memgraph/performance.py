import mgclient
import time
import random
import psutil
import os

# ===== Config =====
HOST = "localhost"
PORT = 7687
LABEL = "Product"
ID_FIELD = "productId"         # <- dùng đúng field đã index
REL_TYPE = "BOUGHT_TOGETHER"
RUNS = 10
WARMUP = 2

def measure_performance(cursor, query, params=None, runs=RUNS, warmup=WARMUP):
    params = params or {}
    process = psutil.Process(os.getpid())
    # warm-up
    for _ in range(warmup):
        cursor.execute(query, params); cursor.fetchall()
    # đo
    times = []
    cpu_percents = []
    mem_usages = []
    for _ in range(runs):
        process.cpu_percent(interval=None)  # non-blocking, call once before loop to initialize
        mem_before = process.memory_info().rss
        t0 = time.perf_counter()
        cursor.execute(query, params); cursor.fetchall()
        t1 = time.perf_counter()
        cpu_percent = process.cpu_percent(interval=None)
        mem_after = process.memory_info().rss
        times.append(t1 - t0)
        cpu_percents.append(cpu_percent)
        mem_usages.append(mem_after)

    avg_time = sum(times)/len(times)
    avg_cpu = sum(cpu_percents)/len(cpu_percents)
    avg_mem = sum(mem_usages)/len(mem_usages)
    return avg_time, avg_cpu, avg_mem

def main():
    conn = mgclient.connect(host=HOST, port=PORT)
    conn.autocommit = False
    cursor = conn.cursor()

    # 1) Tạo index (nếu chưa có). Memgraph chưa có IF NOT EXISTS -> try/except
    try:
        cursor.execute(f"CREATE INDEX ON :{LABEL}({ID_FIELD});")
        conn.commit()
        print("[INFO] Index :Product(productId) đã được tạo.")
    except Exception as e:
        conn.rollback()
        print(f"[INFO] Bỏ qua tạo index (có thể đã tồn tại): {e}")

    # 2) Lấy danh sách ID
    cursor.execute(f"MATCH (p:{LABEL}) RETURN p.{ID_FIELD} AS id;")
    product_ids = [row[0] for row in cursor.fetchall()]
    if not product_ids:
        print("[ERROR] Không có node để benchmark."); conn.close(); return

    rnd_id = random.choice(product_ids)
    id1 = random.choice(product_ids)
    id2 = random.choice(product_ids)
    while id2 == id1:
        id2 = random.choice(product_ids)

    # 3) Truy vấn (dùng tham số để ổn định plan) - Chỉnh cho directed graph
    q1 = f"MATCH (p:{LABEL} {{{ID_FIELD}: $id}}) RETURN p;"  # Q1 không đổi
    q2 = f"MATCH (p:{LABEL} {{{ID_FIELD}: $id}})-[:{REL_TYPE}]->(n:{LABEL}) RETURN n;"  # Outgoing neighbors
    q3 = (
        f"MATCH (p:{LABEL} {{{ID_FIELD}: $id}})"
        f"-[:{REL_TYPE}]->(:{LABEL})-[:{REL_TYPE}]->(n:{LABEL}) "
        f"WHERE n.{ID_FIELD} <> $id RETURN DISTINCT n;"
    )
    # shortestPath directed
    
    q4 = (
        f"MATCH path=(n {{{ID_FIELD}: $id1}})-[:{REL_TYPE} *ALLSHORTEST (r, n | 1)]-(m {{{ID_FIELD}: $id2}}) "
        "RETURN path;"
    )
    # PageRank (MAGE) – True: directed
    q5 = "CALL pagerank.get() YIELD node, rank RETURN node, rank ORDER BY rank DESC LIMIT 5;"

    # 4) Đo thời gian
    print("\n==== Benchmark (avg over runs, warmup excluded) ====")
    t1, c1, m1 = measure_performance(cursor, q1, {"id": rnd_id})
    print(f"Q1 Single Node Lookup ({ID_FIELD}={rnd_id}): {t1:.4f}s, CPU: {c1:.2f}%, Memory: {m1 / 1024 / 1024:.2f} MB")

    t2, c2, m2 = measure_performance(cursor, q2, {"id": rnd_id})
    print(f"Q2 1-hop Neighbors (outgoing): {t2:.4f}s, CPU: {c2:.2f}%, Memory: {m2 / 1024 / 1024:.2f} MB")

    t3, c3, m3 = measure_performance(cursor, q3, {"id": rnd_id})
    print(f"Q3 2-hop Neighbors (directed): {t3:.4f}s, CPU: {c3:.2f}%, Memory: {m3 / 1024 / 1024:.2f} MB")

    t4, c4, m4 = measure_performance(cursor, q4, {"id1": id1, "id2": id2}, runs=5, warmup=1)
    print(f"Q4 Shortest Path ({id1}→{id2}): {t4:.4f}s, CPU: {c4:.2f}%, Memory: {m4 / 1024 / 1024:.2f} MB")

    t5, c5, m5 = measure_performance(cursor, q5, runs=1, warmup=0)
    print(f"Q5 PageRank (MAGE, directed): {t5:.4f}s, CPU: {c5:.2f}%, Memory: {m5 / 1024 / 1024:.2f} MB")

    conn.close()

if __name__ == "__main__":
    main()