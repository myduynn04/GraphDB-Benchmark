#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import subprocess
import time
import os
import json
from neo4j import GraphDatabase

# ===================== CẤU HÌNH MẶC ĐỊNH =====================
PROJECT_ROOT = os.path.abspath(os.path.dirname(__file__))
DATA_PROCESSED_PATH = "D:\Dowload\Paper\BenchmarkGraphDB\data_processed"

# File CSV đã làm sạch
NODES_CSV = os.getenv("NODES_CSV", "nodes_clean.csv")
EDGES_CSV = os.getenv("EDGES_CSV", "edges_clean.csv")

# Thông tin mô hình
NODE_LABEL = os.getenv("NODE_LABEL", "Product")
ID_FIELD = os.getenv("ID_FIELD", "productId")
REL_TYPE = os.getenv("REL_TYPE", "BOUGHT_TOGETHER")  # ví dụ của bạn

# Neo4j & Docker
NEO4J_IMAGE = os.getenv("NEO4J_IMAGE", "neo4j:5.18.0")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASS = os.getenv("NEO4J_PASS", "password")
NEO4J_PORT_BOLT = os.getenv("NEO4J_PORT_BOLT", "7687")
NEO4J_PORT_HTTP = os.getenv("NEO4J_PORT_HTTP", "7474")
NEO4J_URI = f"bolt://localhost:{NEO4J_PORT_BOLT}"

# Hiệu năng
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10000"))
BUILD_CONSTRAINT_BEFORE = os.getenv("BUILD_CONSTRAINT_BEFORE", "true").lower() == "true"
INCLUDE_TRANSACTIONS = os.getenv("INCLUDE_TRANSACTIONS", "false").lower() == "true"

# Bộ nhớ JVM (tùy máy)
HEAP_INIT = os.getenv("HEAP_INIT", "2G")
HEAP_MAX = os.getenv("HEAP_MAX", "2G")
PAGECACHE = os.getenv("PAGECACHE", "4G")


# ===================== HÀM TIỆN ÍCH =====================
def run_command(cmd):
    print(f"\n[INFO] Chạy lệnh: {' '.join(cmd)}")
    try:
        res = subprocess.run(cmd, check=True, capture_output=True, text=True, encoding="utf-8")
        if res.stdout:
            print(res.stdout.strip())
        print("[SUCCESS] OK")
        return True, res.stdout
    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Exit code {e.returncode}")
        if e.stdout:
            print("--- STDOUT ---\n" + e.stdout)
        if e.stderr:
            print("--- STDERR ---\n" + e.stderr)
        return False, ""

def wait_for_neo4j(uri, user, password, timeout=180):
    print("[INFO] Đợi Neo4j sẵn sàng...")
    start = time.perf_counter()
    while time.perf_counter() - start < timeout:
        try:
            with GraphDatabase.driver(uri, auth=(user, password)) as driver:
                driver.verify_connectivity()
                print("[INFO] Neo4j sẵn sàng.")
                return time.perf_counter() - start
        except Exception:
            time.sleep(1)
    raise TimeoutError("Quá thời gian chờ kết nối Neo4j.")

def wait_for_indexes(uri, user, password, timeout=300):
    print("[INFO] Đợi INDEX/CONSTRAINT ONLINE (nếu có)...")
    start = time.perf_counter()
    with GraphDatabase.driver(uri, auth=(user, password)) as driver:
        with driver.session(database="neo4j") as session:
            while time.perf_counter() - start < timeout:
                rows = list(session.run("SHOW INDEXES YIELD state RETURN state"))
                if not rows:  # không có index nào
                    return 0.0
                states = [r["state"] for r in rows]
                if all(s == "ONLINE" for s in states):
                    return time.perf_counter() - start
                time.sleep(2)
    raise TimeoutError("Index chưa ONLINE trong thời gian chờ.")

def docker_stats_snapshot(container_name):
    ok, out = run_command(['docker', 'stats', '--no-stream', '--format', '{{json .}}', container_name])
    if not ok or not out.strip():
        return None
    try:
        return json.loads(out.strip())
    except Exception:
        return None

def du_on_volume(volume_name, paths):
    details = {}
    total_mb = 0.0
    for p in paths:
        ok, out = run_command([
            'docker', 'run', '--rm',
            '-v', f'{volume_name}:/data',
            NEO4J_IMAGE, 'bash', '-lc',
            f'test -e {p} && du -sb {p} 2>/dev/null || echo 0 {p}'
        ])
        size_b = 0
        if ok and out.strip():
            try:
                size_b = int(out.split()[0])
            except Exception:
                size_b = 0
        size_mb = round(size_b / (1024 * 1024), 2)
        details[p] = size_mb
        total_mb += size_mb
        print(f"[INFO] {p}: {size_mb:.2f} MB")
    return round(total_mb, 2), details

def save_results(path, payload):
    with open(path, "w") as f:
        json.dump(payload, f, indent=2)
    print(f"[INFO] Saved: {path}")


# ===================== HÀM ĐO ONLINE =====================
def measure_neo4j_storage_online():
    ts = time.strftime('%Y%m%d_%H%M%S')
    volume_name = f"neo4j_online_{ts}"
    container_name = f"neo4j-online-{ts}"

    # Kiểm tra CSV
    nodes_path = os.path.join(DATA_PROCESSED_PATH, NODES_CSV)
    edges_path = os.path.join(DATA_PROCESSED_PATH, EDGES_CSV)
    for p in (nodes_path, edges_path):
        if not os.path.exists(p):
            raise FileNotFoundError(f"Thiếu file: {p}")

    # Tạo volume & chạy server
    run_command(['docker', 'volume', 'create', volume_name])

    ok, _ = run_command([
        'docker', 'run', '-d', '--name', container_name,
        '-p', f'{NEO4J_PORT_BOLT}:7687', '-p', f'{NEO4J_PORT_HTTP}:7474',
        '-v', f'{volume_name}:/data',
        '-e', f'NEO4J_AUTH={NEO4J_USER}/{NEO4J_PASS}',
        '-e', f'NEO4J_server_memory_heap_initial__size={HEAP_INIT}',
        '-e', f'NEO4J_server_memory_heap_max__size={HEAP_MAX}',
        '-e', f'NEO4J_server_memory_pagecache_size={PAGECACHE}',
        NEO4J_IMAGE
    ])
    if not ok:
        raise RuntimeError("Không khởi động được Neo4j container.")

    docker_init_time = wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

    # Copy CSV vào import/
    run_command(['docker', 'cp', nodes_path, f'{container_name}:/var/lib/neo4j/import/{NODES_CSV}'])
    run_command(['docker', 'cp', edges_path, f'{container_name}:/var/lib/neo4j/import/{EDGES_CSV}'])

    # Nạp dữ liệu ONLINE
    with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
        with driver.session(database="neo4j") as session:
            index_wait_time_before = 0.0
            if BUILD_CONSTRAINT_BEFORE:
                print("[INFO] Tạo UNIQUE CONSTRAINT trước khi nạp (nếu chưa có)...")
                session.run(
                    f"CREATE CONSTRAINT {NODE_LABEL.lower()}_{ID_FIELD}_uniq IF NOT EXISTS "
                    f"FOR (n:{NODE_LABEL}) REQUIRE n.{ID_FIELD} IS UNIQUE"
                )
                index_wait_time_before = wait_for_indexes(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

            print("[INFO] Nạp NODES bằng LOAD CSV...")
            t0 = time.perf_counter()
            session.run(f"""
                CALL {{
                  LOAD CSV WITH HEADERS FROM 'file:///{NODES_CSV}' AS row
                  CREATE (n:{NODE_LABEL} {{ {ID_FIELD}: toInteger(row.{ID_FIELD}) }})
                }} IN TRANSACTIONS OF {BATCH_SIZE} ROWS
            """)
            nodes_time = time.perf_counter() - t0
            print(f"[KẾT QUẢ] nodes_time_sec = {nodes_time:.4f}")

            print("[INFO] Nạp RELATIONSHIPS bằng LOAD CSV...")
            t1 = time.perf_counter()
            session.run(f"""
                CALL {{
                  LOAD CSV WITH HEADERS FROM 'file:///{EDGES_CSV}' AS row
                  MATCH (a:{NODE_LABEL} {{ {ID_FIELD}: toInteger(row.startNodeId) }})
                  MATCH (b:{NODE_LABEL} {{ {ID_FIELD}: toInteger(row.endNodeId) }})
                  CREATE (a)-[:{REL_TYPE}]->(b)
                }} IN TRANSACTIONS OF {BATCH_SIZE} ROWS
            """)
            rels_time = time.perf_counter() - t1
            print(f"[KẾT QUẢ] rels_time_sec = {rels_time:.4f}")

            # Đếm dữ liệu
            node_count = session.run("MATCH (n) RETURN count(n) AS c").single()["c"]
            rel_count = session.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]

    # Dừng container để đo storage ổn định
    run_command(['docker', 'stop', container_name])

    # Đo dung lượng
    paths = ['/data/databases/neo4j', '/data/schema/neo4j']
    if INCLUDE_TRANSACTIONS:
        paths.append('/data/transactions/neo4j')
    storage_total_mb, breakdown = du_on_volume(volume_name, paths)

    # Khởi động lại để snapshot stats (không bắt buộc)
    run_command(['docker', 'start', container_name])
    wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)
    stats = docker_stats_snapshot(container_name)

    results = {
        "mode": "online_load_csv",
        "image": NEO4J_IMAGE,
        "container": container_name,
        "volume": volume_name,
        "docker_init_time_sec": round(docker_init_time, 4),
        "index_wait_time_before_sec": round(index_wait_time_before, 4) if BUILD_CONSTRAINT_BEFORE else 0.0,
        "nodes_time_sec": round(nodes_time, 4),
        "rels_time_sec": round(rels_time, 4),
        "pure_ingest_time_sec": round(nodes_time + rels_time, 4),
        "node_count": node_count,
        "rel_count": rel_count,
        "storage_footprint_mb": storage_total_mb,
        "storage_breakdown_mb": breakdown,
        "system_stats_post_import": stats
    }

    out_path = os.path.join(PROJECT_ROOT, f"neo4j_storage_online_{time.strftime('%Y%m%d_%H%M%S')}.json")
    save_results(out_path, results)

    print("\n================= TÓM TẮT (ONLINE) =================")
    print(f"Container       : {container_name}")
    print(f"Volume          : {volume_name}")
    print(f"Init (s)        : {results['docker_init_time_sec']}")
    if BUILD_CONSTRAINT_BEFORE:
        print(f"Idx wait (s)    : {results['index_wait_time_before_sec']}")
    print(f"Nodes (s)       : {results['nodes_time_sec']}")
    print(f"Rels  (s)       : {results['rels_time_sec']}")
    print(f"Pure ingest (s) : {results['pure_ingest_time_sec']}")
    print(f"Nodes count     : {results['node_count']}")
    print(f"Rels  count     : {results['rel_count']}")
    print(f"Storage (MB)    : {results['storage_footprint_mb']}")
    print("====================================================")

    # Giữ container chạy để bạn có thể query tiếp
    return results


# ===================== MAIN =====================
if __name__ == "__main__":
    print("Bắt đầu đo STORAGE FOOTPRINT cho Neo4j (ONLINE)...")
    results = measure_neo4j_storage_online()
