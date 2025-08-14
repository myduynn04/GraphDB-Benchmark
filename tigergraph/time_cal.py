import subprocess
import time
import os
import shutil
import json
from pyTigerGraph import TigerGraphConnection

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
DATA_ORIGINAL_PATH = os.path.join(PROJECT_ROOT, 'data_original')
DATA_PROCESSED_PATH = os.path.join(PROJECT_ROOT, 'data_processed')
TIGERGRAPH_DATA_PATH = os.path.join(PROJECT_ROOT, 'tigergraph', 'data')
TIGERGRAPH_VOLUME_NAME = "tigergraph_benchmark_data"

TIGERGRAPH_HOST = "http://localhost"
TIGERGRAPH_GSQL_PORT = 14240
TIGERGRAPH_RESTPP_PORT = 9000
TIGERGRAPH_USER = "tigergraph"
TIGERGRAPH_PASS = "tigergraph"
GRAPH_NAME = "benchmark_graph"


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

def wait_for_tigergraph(host, username, password, graph_name, timeout=300):
    start_time = time.perf_counter()
    time.sleep(60)
    while time.perf_counter() - start_time < timeout:
        try:
            conn = TigerGraphConnection(host=host, username=username, password=password, graphname=graph_name)
            conn.echo()
            print("[INFO] TigerGraph đã sẵn sàng.")
            return time.perf_counter() - start_time
        except:
            print(f"[INFO] Đang đợi TigerGraph khởi động... {time.perf_counter() - start_time:.2f} giây")
            time.sleep(5)
    raise TimeoutError("Không thể kết nối tới TigerGraph trong thời gian chờ.")

def save_results(filename, results):
    with open(filename, 'w') as f:
        json.dump(results, f, indent=2)
    print(f"[INFO] Kết quả đã được lưu vào: {filename}")

# --- HÀM BENCHMARK OFFLINE ---

def benchmark_tigergraph_offline_ingestion(node_label="Product", id_field="productId", rel_type="CO_PURCHASED"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU BENCHMARK: TIGERGRAPH - NẠP OFFLINE (Loading Jobs)")
    print("="*50)

    check_input_files(
        os.path.join(DATA_ORIGINAL_PATH, 'nodes.csv'),
        os.path.join(DATA_ORIGINAL_PATH, 'edges.csv')
    )

    print(f"[INFO] Dọn dẹp thư mục dữ liệu cũ: {TIGERGRAPH_DATA_PATH}")
    if os.path.exists(TIGERGRAPH_DATA_PATH):
        shutil.rmtree(TIGERGRAPH_DATA_PATH)
    os.makedirs(TIGERGRAPH_DATA_PATH)

    run_command(['docker', 'volume', 'create', TIGERGRAPH_VOLUME_NAME])

    temp_container = "tigergraph-temp-import"
    run_command([
        'docker', 'run', '--rm', '--name', temp_container,
        '-v', f'{DATA_ORIGINAL_PATH}:/import',
        '-v', f'{TIGERGRAPH_VOLUME_NAME}:/home/tigergraph/tigergraph/data',
        'tigergraph/community:4.2.0',
        'cp', '/import/nodes.csv', '/import/edges.csv', '/home/tigergraph/tigergraph/data/'
    ])

    command_to_run = [
        'docker', 'run', '--rm',
        '-v', f'{TIGERGRAPH_VOLUME_NAME}:/home/tigergraph/tigergraph/data',
        'tigergraph/community:4.2.0',
        'bash', '-c', 'gsql "DROP ALL; CREATE VERTEX Product (PRIMARY_ID productId INT) WITH primary_id_as_attribute=\"true\"; CREATE DIRECTED EDGE CO_PURCHASED (FROM Product, TO Product); CREATE GRAPH benchmark_graph (Product, CO_PURCHASED); USE GRAPH benchmark_graph"'
    ]

    start_time = time.perf_counter()
    success = run_command(command_to_run)
    end_time = time.perf_counter()

    if success:
        ingestion_time = end_time - start_time
        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Thời gian nạp OFFLINE của TigerGraph: {ingestion_time:.4f} giây")
        print("--------------------------------------------------")

        print("[INFO] Khởi động container để kiểm tra database offline...")
        check_container = "tigergraph-check-offline"
        run_command([
            'docker', 'run', '-d', '--name', check_container,
            '-p', '9000:9000', '-p', '14240:14240',
            '-v', f'{TIGERGRAPH_VOLUME_NAME}:/home/tigergraph/tigergraph/data',
            '--ulimit', 'nofile=100000:100000',
            'tigergraph/community:4.2.0'
        ])
        docker_init_time = wait_for_tigergraph(TIGERGRAPH_HOST, TIGERGRAPH_USER, TIGERGRAPH_PASS)

        try:
            conn = TigerGraphConnection(
                host=TIGERGRAPH_HOST,
                username=TIGERGRAPH_USER,
                password=TIGERGRAPH_PASS,
                graphname=GRAPH_NAME
            )

            node_count = conn.getVertexCount(node_label)
            print(f"[KẾT QUẢ] Số node trong database: {node_count}")
            rel_count = conn.getEdgeCount(rel_type)
            print(f"[KẾT QUẢ] Số relationship trong database: {rel_count}")
            sample_nodes = conn.getVertices(node_label, limit=5)
            sample_node_ids = [vertex['attributes'][id_field] for vertex in sample_nodes]
            print(f"[KẾT QUẢ] Mẫu 5 node: {sample_node_ids}")
            sample_edges = conn.getEdgesByType(rel_type, limit=5)
            sample_rels = [(edge['from_id'], edge['to_id']) for edge in sample_edges]
            print(f"[KẾT QUẢ] Mẫu 5 relationship: {sample_rels}")
            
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
            run_command(['docker', 'volume', 'rm', TIGERGRAPH_VOLUME_NAME])

        return ingestion_time
    return None

# --- HÀM BENCHMARK ONLINE ---

def benchmark_tigergraph_online_ingestion(node_label="Product", id_field="productId", rel_type="CO_PURCHASED"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU BENCHMARK: TIGERGRAPH - NẠP ONLINE (Loading Jobs)")
    print("="*50)
    container_name = "tigergraph-benchmark-online"

    check_input_files(
        os.path.join(DATA_PROCESSED_PATH, 'nodes_clean.csv'),
        os.path.join(DATA_PROCESSED_PATH, 'edges_clean.csv')
    )

    subprocess.run(['docker', 'stop', container_name], capture_output=True, check=False)
    subprocess.run(['docker', 'rm', container_name], capture_output=True, check=False)

    print("[INFO] Khởi động container TigerGraph...")
    start_docker_time = time.perf_counter()
    run_command([
        'docker', 'run', '-d', '--rm', '--name', container_name,
        '-p', '9000:9000', '-p', '14240:14240',
        '-v', f'{DATA_PROCESSED_PATH}:/import',
        'tigergraph/community:4.2.0'
    ])
    
    

    docker_init_time = wait_for_tigergraph(TIGERGRAPH_HOST, TIGERGRAPH_USER, TIGERGRAPH_PASS, GRAPH_NAME)

    try:
        conn = TigerGraphConnection(
            host=TIGERGRAPH_HOST,
            username=TIGERGRAPH_USER,
            password=TIGERGRAPH_PASS,
            graphname=GRAPH_NAME
        )

        total_start_time = time.perf_counter()

        # Định nghĩa schema
        print("  - Bước 1: Tạo schema...")
        constraint_start = time.perf_counter()
        conn.gsql(f"""
            DROP ALL
            CREATE VERTEX {node_label} (PRIMARY_ID {id_field} INT) WITH primary_id_as_attribute="true"
            CREATE DIRECTED EDGE {rel_type} (FROM {node_label}, TO {node_label})
            CREATE GRAPH {GRAPH_NAME} ({node_label}, {rel_type})
            """)

        constraint_time = time.perf_counter() - constraint_start
        print(f"    [KẾT QUẢ] Thời gian tạo schema: {constraint_time:.4f} giây")

        # Tạo và chạy loading job cho nodes
        print("  - Bước 2: Nạp nodes từ nodes_clean.csv...")
        nodes_start = time.perf_counter()
        # Chạy USE GRAPH trước

        # Tạo loading job
        conn.gsql(f"""
        USE GRAPH {GRAPH_NAME}

        CREATE LOADING JOB load_nodes {{
            DEFINE FILENAME f = "/import/nodes_clean.csv";
            LOAD f TO VERTEX {node_label} VALUES($"{id_field}") USING header="true", separator=",";
        }}
        """)

        print("    [INFO] Đang nạp nodes...")
        conn.runLoadingJobWithFile(filePath="./data_processed/nodes_clean.csv", fileTag="f", jobName="load_nodes")
        nodes_time = time.perf_counter() - nodes_start
        print(f"    [KẾT QUẢ] Thời gian nạp nodes: {nodes_time:.4f} giây")

        # Tạo và chạy loading job cho edges
        print("  - Bước 3: Nạp relationships từ edges_clean.csv...")
        rels_start = time.perf_counter()
        conn.gsql(f"""
        USE GRAPH {GRAPH_NAME}

        CREATE LOADING JOB load_edges{{
          DEFINE FILENAME f = "/import/edges_clean.csv";
          LOAD f TO EDGE {rel_type} VALUES ($"startNodeId", $"endNodeId") USING header="true", separator=",";
        }}
        """)
        conn.runLoadingJobWithFile(filePath="./data_processed/edges_clean.csv", fileTag="f", jobName="load_edges")
        rels_time = time.perf_counter() - rels_start
        print(f"    [KẾT QUẢ] Thời gian nạp relationships: {rels_time:.4f} giây")

        total_end_time = time.perf_counter()
        total_online_time = total_end_time - total_start_time

        # Kiểm tra dữ liệu
        print("  - Bước 4: Kiểm tra dữ liệu trong database...")
        node_count = conn.getVertexCount(node_label)
        print(type(node_count))
        print(f"    [KẾT QUẢ] Số node trong database: {node_count}")

        rel_count = conn.getEdgeCount(rel_type)
        print(f"    [KẾT QUẢ] Số relationship trong database: {rel_count}")

        sample_nodes = conn.getVertices(node_label, limit=5)
        sample_node_ids = [vertex['attributes'][id_field] for vertex in sample_nodes]
        print(f"    [KẾT QUẢ] Mẫu 5 node: {sample_node_ids}")

        # sample_edges = conn.getEdgesByType(rel_type, limit=2)
        # sample_rels = [(edge['from_id'], edge['to_id']) for edge in sample_edges]
        # print(f"    [KẾT QUẢ] Mẫu 2 relationship: {sample_rels}")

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
        print(f"[KẾT QUẢ] Tổng thời gian nạp ONLINE (bao gồm schema): {total_online_time:.4f} giây")
        print(f"[KẾT QUẢ] Thời gian tạo schema: {constraint_time:.4f} giây")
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
    print("Bắt đầu quy trình benchmark cho TigerGraph...")

    # Chạy 5 lần benchmark
    num_runs = 1
    offline_times = []
    online_times = []

    for run in range(1, num_runs + 1):
        print(f"\n===== LẦN CHẠY THỨ {run} =====")
        # offline_time = benchmark_tigergraph_offline_ingestion()
        total_online_time, constraint_time, nodes_time, rels_time = benchmark_tigergraph_online_ingestion()

        offline_times.append(0)
        online_times.append(total_online_time)
    print(online_times)
    # Không xóa file CSV
    # cleanup_temp_files(DATA_ORIGINAL_PATH, DATA_PROCESSED_PATH)

    print("\n================= TỔNG KẾT TIGERGRAPH (5 LẦN CHẠY) =================")
    for run in range(num_runs):
        print(f"\nLần chạy {run + 1}:")
        if offline_times[run] is not None:
            print(f"  Thời gian nạp Offline (Loading Jobs): {offline_times[run]:.4f} giây")
        else:
            print("  Phép đo nạp Offline thất bại.")
        if online_times[run] is not None:
            print(f"  Tổng thời gian nạp Online (bao gồm schema): {online_times[run]:.4f} giây")
            if offline_times[run] is not None and offline_times[run] > 0:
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