import subprocess
import time
import os
import shutil
import json
import csv
import threading
from pyTigerGraph import TigerGraphConnection
import re


# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
DATA_ORIGINAL_PATH = os.path.join(PROJECT_ROOT, 'data_original')
DATA_PROCESSED_PATH = os.path.join(PROJECT_ROOT, 'data_processed')
TIGERGRAPH_DATA_PATH = os.path.join(PROJECT_ROOT, 'tigergraph', 'data')
TIGERGRAPH_VOLUME_NAME = f"tigergraph_benchmark_data_{time.strftime('%Y%m%d_%H%M%S')}"

TIGERGRAPH_PORT_REST = os.getenv('TIGERGRAPH_PORT_REST', '9000')
TIGERGRAPH_PORT_GSQL = os.getenv('TIGERGRAPH_PORT_GSQL', '14240')
TIGERGRAPH_HOST = f"http://localhost"
TIGERGRAPH_GRAPH_NAME = 'MyGraph'

TIGERGRAPH_USER = os.getenv('TIGERGRAPH_USER', 'tigergraph')
TIGERGRAPH_PASS = os.getenv('TIGERGRAPH_PASS', 'tigergraph')

# --- CÁC HÀM HỖ TRỢ ---

def run_command(command):
    print(f"\n[INFO] Đang thực thi lệnh: {' '.join(command)}")
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding='utf-8')
        if result.stdout:
            print(result.stdout)
        print("[SUCCESS] Lệnh thực thi thành công.")
        return True, result.stdout
    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Lệnh thất bại với mã lỗi {e.returncode}")
        if e.stdout:
            print("--- Output (stdout) ---")
            print(e.stdout)
        if e.stderr:
            print("--- Lỗi (stderr) ---")
            print(e.stderr)
        return False, ""

def check_input_files(*files):
    def has_marker(cols, marker):
        return any(marker in c for c in cols)

    for file_path in files:
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File không tồn tại: {file_path}")
        with open(file_path, 'r', newline='') as f:
            reader = csv.reader(f)
            header = next(reader, None)
            if not header:
                raise ValueError(f"File {file_path} không có header hợp lệ")
            if file_path.endswith('nodes.csv'):
                if not has_marker(header, ':ID'):
                    raise ValueError("nodes.csv cần có một cột chứa ':ID' (ví dụ ':ID' hoặc 'myId:ID(Product)')")
            elif file_path.endswith('edges.csv'):
                if not has_marker(header, ':START_ID') or not has_marker(header, ':END_ID') or not has_marker(header, ':TYPE'):
                    raise ValueError("edges.csv cần có ':START_ID', ':END_ID' và ':TYPE'")
    print("[INFO] Tất cả file đầu vào đã được kiểm tra.")

def wait_for_tigergraph(host, username, password, graph_name, timeout=300):
    start_time = time.perf_counter()
    time.sleep(60)
    while time.perf_counter() - start_time < timeout:
        try:
            conn = TigerGraphConnection(host=host, username=username, password=password, graphname=graph_name)
            
            print(conn.echo())
            print("[INFO] TigerGraph đã sẵn sàng.")
            return time.perf_counter() - start_time
        except Exception as e:
            print(f"[ERROR] Không thể kết nối tới TigerGraph: {e}")
            print(f"[INFO] Đang đợi TigerGraph khởi động... {time.perf_counter() - start_time:.2f} giây")
            time.sleep(5)
    raise TimeoutError("Không thể kết nối tới TigerGraph trong thời gian chờ.")

def wait_for_indexes_tigergraph(conn, vertex_type, attribute_name, timeout=300):
    # TigerGraph có thể không cần đợi index như Neo4j, nhưng kiểm tra nếu có index
    conn.gsql(f"CREATE INDEX INDEX_N ON {vertex_type}({attribute_name})")
    gsql_build = f"BUILD INDEX INDEX_N;"
    result = conn.gsql(gsql_build)
    print(result)
    return 0.0

def parse_status_from_result(result):
    """
    Giả sử kết quả dạng chuỗi hoặc dict có thông tin trạng thái job,
    bạn cần extract trạng thái (ví dụ: RUNNING, FINISHED, FAILED).
    Ví dụ đơn giản với regex:
    """
    # Chuyển result sang chuỗi (nếu cần)
    result_str = str(result)
    # Tìm pattern trạng thái (bạn tùy chỉnh theo output thật)
    match = re.search(r"Status\s*:\s*(\w+)", result_str, re.IGNORECASE)
    if match:
        return match.group(1).upper()
    return None

def wait_for_loading_job(conn, job_id, interval=5):
    while True:
        result = conn.gsql(f"""
                           USE GRAPH {TIGERGRAPH_GRAPH_NAME}
                           SHOW LOADING STATUS {job_id}""")
        status = 'RUNNING' not in result
        if status:
            print(f"Loading job {job_id} finished successfully.")
            break
        print(f"Loading job {job_id} status: {status}")
        time.sleep(interval)

def docker_stats_snapshot(container_name):
    ok, out = run_command(['docker', 'stats', '--no-stream', '--format', '{{json .}}', container_name])
    if not ok or not out.strip():
        return None
    try:
        s = json.loads(out.strip())
        return {"cpu_percent": s.get('CPUPerc', 'N/A'), "mem_usage": s.get('MemUsage', 'N/A')}
    except:
        return None

def du_on_volume(volume_name, paths):
    """Chạy du -sb trên VOLUME (không phụ thuộc container đang chạy/dừng)."""
    details = {}
    total_mb = 0.0
    for p in paths:
        ok, out = run_command([
            'docker', 'run', '--rm',
            '-v', f'{volume_name}:/data',
            'tigergraph/community:4.2.0', 'du -sb {p} 2>/dev/null'
        ])
        size_b = 0
        if ok and out.strip():
            try:
                size_b = int(out.split()[0])
            except:
                size_b = 0
        size_mb = round(size_b / (1024*1024), 2)
        details[p] = size_mb
        total_mb += size_mb
        print(f"[INFO] {p}: {size_mb:.2f} MB")
    return round(total_mb, 2), details

def du_on_container(container_name, paths):
    """Chạy du -sb trên các đường dẫn trong container đang hoạt động."""
    details = {}
    total_mb = 0.0
    
    # Kiểm tra xem container có đang chạy không
    ok, out = run_command(['docker', 'ps', '-q', '-f', f'name={container_name}'])
    if not ok or not out.strip():
        print(f"[ERROR] Container '{container_name}' is not running.")
        return 0.0, details

    for p in paths:
        # Chạy lệnh du -sb trên container đang chạy để có kết quả chính xác bằng byte
        cmd = [
            'docker', 'exec', container_name, 'bash', '-lc',
            f'test -e {p} && du -sb {p} 2>/dev/null || echo 0'
        ]
        ok, out = run_command(cmd)
        size_b = 0
        if ok and out.strip():
            try:
                # output của du -sb là "12345 /path", ta chỉ cần lấy số đầu tiên
                size_b = int(out.split()[0])
            except (ValueError, IndexError):
                size_b = 0
        
        size_mb = round(size_b / (1024 * 1024), 2)
        details[p] = size_mb
        total_mb += size_mb
        print(f"[INFO] {p}: {size_mb:.2f} MB")
    
    return round(total_mb, 2), details

def cleanup_resources(container_name, volume_name):
    print(f"[INFO] Dọn dẹp container {container_name} và volume {volume_name}...")
    run_command(['docker', 'stop', container_name])
    run_command(['docker', 'rm', container_name])
    run_command(['docker', 'volume', 'rm', volume_name])
    print("[INFO] Dọn dẹp hoàn tất.")

def save_results(filename, results):
    with open(filename, 'w') as f:
        json.dump(results, f, indent=2)
    print(f"[INFO] Kết quả đã được lưu vào: {filename}")

# --- HÀM CHÍNH: ĐO STORAGE FOOTPRINT ---
def measure_tigergraph_storage(
    vertex_type="Product",
    edge_type="CO_PURCHASED",
    id_field="productId",
    include_logs=False  # False = đo "database thuần"
):
    print("\n" + "="*50)
    print("  BẮT ĐẦU ĐO STORAGE FOOTPRINT: TIGERGRAPH")
    print("="*50)
    check_container = "tigergraph-storage-check"
    check_input_files(
        os.path.join(DATA_PROCESSED_PATH, 'nodes_clean.csv'),
        os.path.join(DATA_PROCESSED_PATH, 'edges_clean.csv')
    )

    subprocess.run(['docker', 'stop', check_container], capture_output=True, check=False)
    subprocess.run(['docker', 'rm', check_container], capture_output=True, check=False)
    run_command(['docker', 'volume', 'create', TIGERGRAPH_VOLUME_NAME])

    print("[INFO] Khởi động container TigerGraph...")
    run_command([
        'docker', 'run', '-d', '--name', check_container,
        '-p', '9000:9000', '-p', '14240:14240',
        '-v', f'{DATA_PROCESSED_PATH}:/import',
        'tigergraph/community:4.2.0',
    ])
    
    docker_init_time = wait_for_tigergraph(TIGERGRAPH_HOST, TIGERGRAPH_USER, TIGERGRAPH_PASS, TIGERGRAPH_GRAPH_NAME)

    try:
        conn = TigerGraphConnection(
            host=TIGERGRAPH_HOST,
            username=TIGERGRAPH_USER,
            password=TIGERGRAPH_PASS,
            graphname=TIGERGRAPH_GRAPH_NAME
        )

        # Định nghĩa schema
        print("  - Bước 1: Tạo schema...")
        conn.gsql(f"""
            DROP ALL
            CREATE VERTEX {vertex_type} (PRIMARY_ID {id_field} INT) WITH primary_id_as_attribute="true"
            CREATE DIRECTED EDGE {edge_type} (FROM {vertex_type}, TO {vertex_type})
            CREATE GRAPH {TIGERGRAPH_GRAPH_NAME} ({vertex_type}, {edge_type})
            """)
        print("  - Bước 2: Nạp nodes từ nodes_clean.csv...")

        # Tạo loading job
        conn.gsql(f"""
        USE GRAPH {TIGERGRAPH_GRAPH_NAME}

        CREATE LOADING JOB load_nodes {{
            DEFINE FILENAME f = "/import/nodes_clean.csv";
            LOAD f TO VERTEX {vertex_type} VALUES($"{id_field}") USING header="true", separator=",";
        }}
        """)
        print("  - Bước 3: Nạp relationships từ edges_clean.csv...")

        # Tạo và chạy loading job cho edges
        conn.gsql(f"""
        USE GRAPH {TIGERGRAPH_GRAPH_NAME}

        CREATE LOADING JOB load_edges{{
          DEFINE FILENAME f = "/import/edges_clean.csv";
          LOAD f TO EDGE {edge_type} VALUES ($"startNodeId", $"endNodeId") USING header="true", separator=",";
        }}
        """)

        # Run loading jobs
        start_time = time.perf_counter()
        conn.runLoadingJobWithFile(filePath="./data_processed/nodes_clean.csv", fileTag="f", jobName="load_nodes")
        wait_for_loading_job(conn, "load_nodes")
        conn.runLoadingJobWithFile(filePath="./data_processed/edges_clean.csv", fileTag="f", jobName="load_edges")
        wait_for_loading_job(conn, "load_edges")
        end_time = time.perf_counter()

        ingestion_time = end_time - start_time
        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Thời gian nạp của TigerGraph: {ingestion_time:.4f} giây")
        print("--------------------------------------------------")

        index_wait_time = 0 # wait_for_indexes_tigergraph(conn, vertex_type, id_field)

        # STOP để đo ổn định
        print("[INFO] Dừng container để đo dung lượng...")
        # run_command(['docker', 'stop', check_container])
        
        # Đo dung lượng trên volume (thư mục data chính của TigerGraph)
        paths = ['/home/tigergraph/tigergraph/data/gstore']  # Điều chỉnh phiên bản nếu cần
        if include_logs:
            paths.append('/home/tigergraph/tigergraph/logs')
        storage_size_mb, size_details = du_on_container(check_container, paths)
        if storage_size_mb is None:
            raise RuntimeError("Không thể đo dung lượng lưu trữ.")

        print(f"[KẾT QUẢ] Storage Footprint (MB): {storage_size_mb:.2f}")

        # START lại để kiểm tra dữ liệu và snapshot stats

        node_count = conn.getVertexCount(vertex_type)
        rel_count = conn.getEdgeCount(edge_type)
        print(f"[KẾT QUẢ] Số vertex: {node_count} | Số edge: {rel_count}")

        system_stats_post_import = docker_stats_snapshot(check_container)

        results = {
            "ingestion_time_sec": round(ingestion_time, 4),
            "docker_init_time_sec": round(docker_init_time, 4),
            "index_wait_time_sec": round(index_wait_time, 4),
            "vertex_count": node_count,
            "edge_count": rel_count,
            "storage_footprint_mb": storage_size_mb,
            "storage_breakdown_mb": size_details,
            "system_stats_post_import": system_stats_post_import
        }
        save_results(os.path.join(PROJECT_ROOT, f"tigergraph_storage_results_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        # Giữ container cho các test truy vấn tiếp theo
        print("[INFO] Container được giữ lại để đo hiệu năng truy vấn.")
        return ingestion_time, storage_size_mb, check_container

    except Exception as e:
        print(f"[ERROR] Lỗi khi kiểm tra dữ liệu hoặc đo dung lượng: {e}")
        cleanup_resources(check_container, TIGERGRAPH_VOLUME_NAME)
        return None, None, None

# --- HÀM MAIN ---
if __name__ == "__main__":
    print("Bắt đầu đo STORAGE FOOTPRINT cho TigerGraph...")
    ingestion_time, storage_mb, container_name = measure_tigergraph_storage()
    print("\n================= TỔNG KẾT TIGERGRAPH =================")
    if ingestion_time is not None and storage_mb is not None:
        print(f"Thời gian nạp: {ingestion_time:.4f} giây")
        print(f"Storage Footprint: {storage_mb:.2f} MB")
        print(f"Container {container_name} được giữ lại để đo hiệu năng truy vấn.")
    else:
        print("Phép đo dung lượng lưu trữ thất bại.")
    print("===================================================")