import subprocess
import time
import os
import shutil
import json
from neo4j import GraphDatabase

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
DATA_ORIGINAL_PATH = os.path.join(PROJECT_ROOT, 'data_original')
DATA_PROCESSED_PATH = os.path.join(PROJECT_ROOT, 'data_processed')
NEO4J_DATA_PATH = os.path.join(PROJECT_ROOT, 'neo4j', 'data')
NEO4J_VOLUME_NAME = "neo4j_benchmark_data"

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "password"

# --- CÁC HÀM HỖ TRỢ ---

def run_command(command):
    print(f"\n[INFO] Đang thực thi lệnh: {' '.join(command)}")
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding='utf-8')
        if result.stdout:
            print(result.stdout)
        print("[SUCCESS] Lệnh thực thi thành công.")
        return True
    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Lệnh thất bại với mã lỗi {e.returncode}")
        if e.stdout:
            print("--- Output (stdout) ---")
            print(e.stdout)
        if e.stderr:
            print("--- Lỗi (stderr) ---")
            print(e.stderr)
        return False

def check_input_files(*files):
    for file_path in files:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File không tồn tại: {file_path}")
    print("[INFO] Tất cả file đầu vào đã được kiểm tra.")

def cleanup_temp_files(*dirs):
    for dir_path in dirs:
        if os.path.exists(dir_path):
            for item in os.listdir(dir_path):
                item_path = os.path.join(dir_path, item)
                if os.path.isfile(item_path) and not item.endswith('.csv'):
                    os.remove(item_path)
                elif os.path.isdir(item_path):
                    shutil.rmtree(item_path)
            print(f"[INFO] Đã dọn dẹp thư mục, giữ lại file CSV: {dir_path}")

def wait_for_neo4j(uri, user, password, timeout=60):
    start_time = time.perf_counter()
    while time.perf_counter() - start_time < timeout:
        try:
            with GraphDatabase.driver(uri, auth=(user, password)) as driver:
                driver.verify_connectivity()
                print("[INFO] Neo4j đã sẵn sàng.")
                return time.perf_counter() - start_time
        except:
            time.sleep(1)
    raise TimeoutError("Không thể kết nối tới Neo4j trong thời gian chờ.")

def save_results(filename, results):
    with open(filename, 'w') as f:
        json.dump(results, f, indent=2)
    print(f"[INFO] Kết quả đã được lưu vào: {filename}")

# --- HÀM BENCHMARK OFFLINE ---

def benchmark_neo4j_offline_ingestion(node_label="Product", id_field="productId", rel_type="CO_PURCHASED"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU BENCHMARK: NEO4J - NẠP OFFLINE (neo4j-admin)")
    print("="*50)

    check_input_files(
        os.path.join(DATA_ORIGINAL_PATH, 'nodes.csv'),
        os.path.join(DATA_ORIGINAL_PATH, 'edges.csv')
    )

    print(f"[INFO] Dọn dẹp thư mục dữ liệu cũ: {NEO4J_DATA_PATH}")
    if os.path.exists(NEO4J_DATA_PATH):
        shutil.rmtree(NEO4J_DATA_PATH)
    os.makedirs(NEO4J_DATA_PATH)

    run_command(['docker', 'volume', 'create', NEO4J_VOLUME_NAME])

    temp_container = "neo4j-temp-import"
    run_command([
        'docker', 'run', '--rm', '--name', temp_container,
        '-v', f'{DATA_ORIGINAL_PATH}:/import',
        '-v', f'{NEO4J_VOLUME_NAME}:/data',
        'neo4j:5.18.0',
        'cp', '/import/nodes.csv', '/import/edges.csv', '/data/'
    ])

    command_to_run = [
        'docker', 'run', '--rm',
        '-v', f'{NEO4J_VOLUME_NAME}:/data',
        'neo4j:5.18.0',
        'neo4j-admin', 'database', 'import', 'full', '--overwrite-destination=true',
        f'--nodes={node_label}=/data/nodes.csv',
        f'--relationships={rel_type}=/data/edges.csv'
    ]

    start_time = time.perf_counter()
    success = run_command(command_to_run)
    end_time = time.perf_counter()

    if success:
        ingestion_time = end_time - start_time
        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Thời gian nạp OFFLINE của Neo4j: {ingestion_time:.4f} giây")
        print("--------------------------------------------------")

        print("[INFO] Khởi động container để kiểm tra database offline...")
        check_container = "neo4j-check-offline"
        run_command([
            'docker', 'run', '-d', '--name', check_container,
            '-p', '7687:7687', '-p', '7474:7474',
            '-v', f'{NEO4J_VOLUME_NAME}:/data',
            '--env', f'NEO4J_AUTH={NEO4J_USER}/{NEO4J_PASS}',
            'neo4j:5.18.0'
        ])
        docker_init_time = wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

        try:
            with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
                with driver.session(database="neo4j") as session:
                    node_count = session.run("MATCH (n) RETURN count(n) AS count").single()["count"]
                    print(f"[KẾT QUẢ] Số node trong database: {node_count}")
                    rel_count = session.run("MATCH ()-[r]->() RETURN count(r) AS count").single()["count"]
                    print(f"[KẾT QUẢ] Số relationship trong database: {rel_count}")
                    sample_nodes = session.run(f"MATCH (p:{node_label}) RETURN p.{id_field} AS id LIMIT 5").values()
                    print(f"[KẾT QUẢ] Mẫu 5 node: {[row[0] for row in sample_nodes]}")
                    sample_rels = session.run(f"MATCH (p1)-[:{rel_type}]->(p2) RETURN p1.{id_field}, p2.{id_field} LIMIT 5").values()
                    print(f"[KẾT QUẢ] Mẫu 5 relationship: {[(row[0], row[1]) for row in sample_rels]}")
                    
                    results = {
                        "ingestion_time": ingestion_time,
                        "docker_init_time": docker_init_time,
                        "node_count": node_count,
                        "rel_count": rel_count
                    }
                    save_results(os.path.join(PROJECT_ROOT, f"offline_benchmark_results_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)
        finally:
            subprocess.run(['docker', 'stop', check_container], capture_output=True, check=False)
            subprocess.run(['docker', 'rm', check_container], capture_output=True, check=False)
            run_command(['docker', 'volume', 'rm', NEO4J_VOLUME_NAME])

        return ingestion_time
    return None

# --- HÀM BENCHMARK ONLINE ---

def benchmark_neo4j_online_ingestion(node_label="Product", id_field="productId", rel_type="CO_PURCHASED"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU BENCHMARK: NEO4J - NẠP ONLINE (LOAD CSV)")
    print("="*50)

    container_name = "neo4j-benchmark-online"

    check_input_files(
        os.path.join(DATA_PROCESSED_PATH, 'nodes_clean.csv'),
        os.path.join(DATA_PROCESSED_PATH, 'edges_clean.csv')
    )

    subprocess.run(['docker', 'stop', container_name], capture_output=True, check=False)
    subprocess.run(['docker', 'rm', container_name], capture_output=True, check=False)

    print("[INFO] Khởi động container Neo4j...")
    start_docker_time = time.perf_counter()
    run_command([
        'docker', 'run', '-d', '--rm', '--name', container_name,
        '-p', '7687:7687', '-p', '7474:7474',
        '-v', f'{DATA_PROCESSED_PATH}:/import',
        '--env', f'NEO4J_AUTH={NEO4J_USER}/{NEO4J_PASS}',
        'neo4j:5.18.0'
    ])

    docker_init_time = wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

    try:
        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
            with driver.session(database="neo4j") as session:
                total_start_time = time.perf_counter()

                print("  - Bước 1: Tạo constraint...")
                constraint_start = time.perf_counter()
                session.run(f"CREATE CONSTRAINT product_id_constraint IF NOT EXISTS FOR (p:{node_label}) REQUIRE p.{id_field} IS UNIQUE")
                constraint_time = time.perf_counter() - constraint_start
                print(f"    [KẾT QUẢ] Thời gian tạo constraint: {constraint_time:.4f} giây")

                print("  - Bước 2: Nạp nodes từ nodes_clean.csv...")
                nodes_start = time.perf_counter()
                session.run(f"""
                    CALL {{
                        LOAD CSV WITH HEADERS FROM 'file:///nodes_clean.csv' AS row
                        CREATE (p:{node_label} {{{id_field}: toInteger(row.{id_field})}})
                    }} IN TRANSACTIONS OF 500 ROWS
                """)
                nodes_time = time.perf_counter() - nodes_start
                print(f"    [KẾT QUẢ] Thời gian nạp nodes: {nodes_time:.4f} giây")

                print("  - Bước 3: Nạp relationships từ edges_clean.csv...")
                rels_start = time.perf_counter()
                session.run(f"""
                    CALL {{
                        LOAD CSV WITH HEADERS FROM 'file:///edges_clean.csv' AS row
                        MATCH (p1:{node_label} {{{id_field}: toInteger(row.startNodeId)}})
                        MATCH (p2:{node_label} {{{id_field}: toInteger(row.endNodeId)}})
                        CREATE (p1)-[:{rel_type}]->(p2)
                    }} IN TRANSACTIONS OF 500 ROWS
                """)
                rels_time = time.perf_counter() - rels_start
                print(f"    [KẾT QUẢ] Thời gian nạp relationships: {rels_time:.4f} giây")

                total_end_time = time.perf_counter()
                total_online_time = total_end_time - total_start_time

                print("  - Bước 4: Kiểm tra dữ liệu trong database...")
                node_count = session.run("MATCH (n) RETURN count(n) AS count").single()["count"]
                print(f"    [KẾT QUẢ] Số node trong database: {node_count}")
                rel_count = session.run("MATCH ()-[r]->() RETURN count(r) AS count").single()["count"]
                print(f"    [KẾT QUẢ] Số relationship trong database: {rel_count}")
                sample_nodes = session.run(f"MATCH (p:{node_label}) RETURN p.{id_field} AS id LIMIT 5").values()
                print(f"    [KẾT QUẢ] Mẫu 5 node: {[row[0] for row in sample_nodes]}")
                sample_rels = session.run(f"MATCH (p1)-[:{rel_type}]->(p2) RETURN p1.{id_field}, p2.{id_field} LIMIT 5").values()
                print(f"    [KẾT QUẢ] Mẫu 5 relationship: {[(row[0], row[1]) for row in sample_rels]}")

                results = {
                    "total_online_time": total_online_time,
                    "constraint_time": constraint_time,
                    "nodes_time": nodes_time,
                    "rels_time": rels_time,
                    "docker_init_time": docker_init_time,
                    "node_count": node_count,
                    "rel_count": rel_count
                }
                save_results(os.path.join(PROJECT_ROOT, f"online_benchmark_results_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Tổng thời gian nạp ONLINE (bao gồm constraint): {total_online_time:.4f} giây")
        print(f"[KẾT QUẢ] Thời gian tạo constraint: {constraint_time:.4f} giây")
        print(f"[KẾT QUẢ] Thời gian nạp nodes: {nodes_time:.4f} giây")
        print(f"[KẾT QUẢ] Thời gian nạp relationships: {rels_time:.4f} giây")
        print(f"[KẾT QUẢ] Thời gian khởi động Docker: {docker_init_time:.4f} giây")
        print("--------------------------------------------------")
        return total_online_time, constraint_time, nodes_time, rels_time

    except Exception as e:
        print(f"[LỖI] Quá trình nạp online thất bại: {e}")
        return None, None, None, None
    finally:
        print("[INFO] Dọn dẹp container online...")
        subprocess.run(['docker', 'stop', container_name], capture_output=True, check=False)
        subprocess.run(['docker', 'rm', container_name], capture_output=True, check=False)

# --- HÀM CHÍNH ---

if __name__ == "__main__":
    print("Bắt đầu quy trình benchmark cho Neo4j...")

    # Chạy 5 lần benchmark
    num_runs = 5
    offline_times = []
    online_times = []

    for run in range(1, num_runs + 1):
        print(f"\n===== LẦN CHẠY THỨ {run} =====")
        offline_time = benchmark_neo4j_offline_ingestion()
        total_online_time, constraint_time, nodes_time, rels_time = benchmark_neo4j_online_ingestion()

        offline_times.append(offline_time)
        online_times.append(total_online_time)

    # Không xóa file CSV
    # cleanup_temp_files(DATA_ORIGINAL_PATH, DATA_PROCESSED_PATH)

    print("\n================= TỔNG KẾT NEO4J (5 LẦN CHẠY) =================")
    for run in range(num_runs):
        print(f"\nLần chạy {run + 1}:")
        if offline_times[run] is not None:
            print(f"  Thời gian nạp Offline (neo4j-admin): {offline_times[run]:.4f} giây")
        else:
            print("  Phép đo nạp Offline thất bại.")
        if online_times[run] is not None:
            print(f"  Tổng thời gian nạp Online (bao gồm constraint): {online_times[run]:.4f} giây")
            if offline_times[run] > 0:
                speed_ratio = online_times[run] / offline_times[run]
                print(f"  [SO SÁNH] Offline nhanh hơn Online {speed_ratio:.2f} lần")
        else:
            print("  Phép đo nạp Online thất bại.")

    # Tính trung bình
    valid_offline_times = [t for t in offline_times if t is not None]
    valid_online_times = [t for t in online_times if t is not None]
    if valid_offline_times:
        avg_offline = sum(valid_offline_times) / len(valid_offline_times)
        print(f"\nThời gian trung bình Offline: {avg_offline:.4f} giây")
    if valid_online_times:
        avg_online = sum(valid_online_times) / len(valid_online_times)
        print(f"Thời gian trung bình Online: {avg_online:.4f} giây")
    print("==============================================================")