import subprocess
import time
import os
import shutil
import json
import csv
import threading
from neo4j import GraphDatabase

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
DATA_ORIGINAL_PATH = os.path.join(PROJECT_ROOT, 'data_original')
DATA_PROCESSED_PATH = os.path.join(PROJECT_ROOT, 'data_processed')
NEO4J_DATA_PATH = os.path.join(PROJECT_ROOT, 'neo4j', 'data')
NEO4J_VOLUME_NAME = f"neo4j_benchmark_data_{time.strftime('%Y%m%d_%H%M%S')}"

NEO4J_PORT_BOLT = os.getenv('NEO4J_PORT_BOLT', '7687')
NEO4J_PORT_HTTP = os.getenv('NEO4J_PORT_HTTP', '7474')
NEO4J_URI = f"bolt://localhost:{NEO4J_PORT_BOLT}"  # đảm bảo sync với port

NEO4J_USER = os.getenv('NEO4J_USER', 'neo4j')
NEO4J_PASS = os.getenv('NEO4J_PASS', 'password')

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

def wait_for_neo4j(uri, user, password, timeout=120):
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

def wait_for_indexes(uri, user, password, timeout=300):
    start_time = time.perf_counter()
    with GraphDatabase.driver(uri, auth=(user, password)) as driver:
        with driver.session(database="neo4j") as session:
            while time.perf_counter() - start_time < timeout:
                rows = list(session.run("SHOW INDEXES YIELD state RETURN state"))
                states = [r["state"] for r in rows]
                if states and all(s == "ONLINE" for s in states):
                    print("[INFO] Tất cả index đã ONLINE.")
                    return time.perf_counter() - start_time
                if not states:
                    print("[INFO] Không có index nào được khai báo.")
                    return 0.0
                print(f"[INFO] Đang đợi index ONLINE... hiện trạng: {states}")
                time.sleep(2)
    raise TimeoutError("Một số index không ONLINE trong thời gian chờ.")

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
            'neo4j:5.18.0', 'bash', '-lc',
            f'test -d {p} && du -sb {p} 2>/dev/null || echo 0 {p}'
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

def measure_neo4j_storage(
    node_label="Product",
    rel_type="CO_PURCHASED",
    include_transactions=False  # False = đo "database thuần"
):
    print("\n" + "="*50)
    print("  BẮT ĐẦU ĐO STORAGE FOOTPRINT: NEO4J (OFFLINE IMPORT)")
    print("="*50)

    check_input_files(
        os.path.join(DATA_ORIGINAL_PATH, 'nodes.csv'),
        os.path.join(DATA_ORIGINAL_PATH, 'edges.csv')
    )

    print(f"[INFO] Dọn dẹp thư mục dữ liệu cũ: {NEO4J_DATA_PATH}")
    if os.path.exists(NEO4J_DATA_PATH):
        shutil.rmtree(NEO4J_DATA_PATH)
    os.makedirs(NEO4J_DATA_PATH, exist_ok=True)

    # Volume mới cho mỗi run để tránh rác
    run_command(['docker', 'volume', 'create', NEO4J_VOLUME_NAME])

    # Copy CSV vào volume
    temp_container = f"neo4j-temp-import-{time.strftime('%Y%m%d_%H%M%S')}"
    
    run_command([
        'docker', 'run', '--rm', '--name', temp_container,
        '-v', f'{DATA_ORIGINAL_PATH}:/import',
        '-v', f'{NEO4J_VOLUME_NAME}:/data',
        'neo4j:5.18.0',
        'cp', '/import/nodes.csv', '/import/edges.csv', '/data/'
    ])
    
    
    # Offline import
    import_container = f"neo4j-import-{time.strftime('%Y%m%d_%H%M%S')}"
    command_to_run = [
        'docker', 'run', '--rm', '--name', import_container,
        '-v', f'{NEO4J_VOLUME_NAME}:/data',
        'neo4j:5.18.0',
        'neo4j-admin', 'database', 'import', 'full', '--overwrite-destination=true',
        f'--nodes={node_label}=/data/nodes.csv',
        f'--relationships={rel_type}=/data/edges.csv'
    ]
    start_time = time.perf_counter()
    success, _ = run_command(command_to_run)
    end_time = time.perf_counter()

    if not success:
        print("[ERROR] Import dữ liệu thất bại.")
        return None, None, None

    ingestion_time = end_time - start_time
    print("\n--------------------------------------------------")
    print(f"[KẾT QUẢ] Thời gian nạp OFFLINE của Neo4j: {ingestion_time:.4f} giây")
    print("--------------------------------------------------")

    # Khởi động server để xác thực & đợi index
    check_container = f"neo4j-storage-check-{time.strftime('%Y%m%d_%H%M%S')}"
    run_command([
        'docker', 'run', '-d', '--name', check_container,
        '-p', f'{NEO4J_PORT_BOLT}:7687', '-p', f'{NEO4J_PORT_HTTP}:7474',
        '-v', f'{NEO4J_VOLUME_NAME}:/data',
        '--env', f'NEO4J_AUTH={NEO4J_USER}/{NEO4J_PASS}',
        'neo4j:5.18.0'
    ])
    docker_init_time = wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

    try:
        index_wait_time = wait_for_indexes(NEO4J_URI, NEO4J_USER, NEO4J_PASS)
        print(f"[INFO] Thời gian đợi index ONLINE: {index_wait_time:.4f} giây")

        # STOP để đo ổn định
        print("[INFO] Dừng container để đo dung lượng...")
        run_command(['docker', 'stop', check_container])

        # Đo dung lượng trên volume (databases + schema [+ transactions tùy chọn])
        '''
        paths = ['/data/databases/neo4j', '/data/schema/neo4j']
        if include_transactions:
            paths.append('/data/transactions/neo4j')
        '''
        paths = ['/data']
        storage_size_mb, size_details = du_on_volume(NEO4J_VOLUME_NAME, paths)
        if storage_size_mb is None:
            raise RuntimeError("Không thể đo dung lượng lưu trữ.")

        print(f"[KẾT QUẢ] Storage Footprint (MB): {storage_size_mb:.2f}")

        # START lại để kiểm tra dữ liệu và snapshot stats (không bắt buộc cho Storage Footprint)
        run_command(['docker', 'start', check_container])
        wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
            with driver.session(database="neo4j") as session:
                node_count = session.run("MATCH (n) RETURN count(n) AS count").single()["count"]
                rel_count = session.run("MATCH ()-[r]->() RETURN count(r) AS count").single()["count"]
                print(f"[KẾT QUẢ] Số node: {node_count} | Số relationship: {rel_count}")

        system_stats_post_import = docker_stats_snapshot(check_container)

        results = {
            "ingestion_time_sec": round(ingestion_time, 4),
            "docker_init_time_sec": round(docker_init_time, 4),
            "index_wait_time_sec": round(index_wait_time, 4),
            "node_count": node_count,
            "rel_count": rel_count,
            "storage_footprint_mb": storage_size_mb,
            "storage_breakdown_mb": size_details,
            "system_stats_post_import": system_stats_post_import
        }
        save_results(os.path.join(PROJECT_ROOT, f"neo4j_storage_results_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        # Giữ container cho các test truy vấn tiếp theo
        print("[INFO] Container được giữ lại để đo hiệu năng truy vấn.")
        return ingestion_time, storage_size_mb, check_container

    except Exception as e:
        print(f"[ERROR] Lỗi khi kiểm tra dữ liệu hoặc đo dung lượng: {e}")
        cleanup_resources(check_container, NEO4J_VOLUME_NAME)
        return None, None, None

# --- HÀM MAIN ---
if __name__ == "__main__":
    print("Bắt đầu đo STORAGE FOOTPRINT cho Neo4j...")
    ingestion_time, storage_mb, container_name = measure_neo4j_storage(include_transactions=False)
    print("\n================= TỔNG KẾT NEO4J =================")
    if ingestion_time is not None and storage_mb is not None:
        print(f"Thời gian nạp Offline: {ingestion_time:.4f} giây")
        print(f"Storage Footprint (databases + schema): {storage_mb:.2f} MB")
        print(f"Container {container_name} được giữ lại để đo hiệu năng truy vấn.")
    else:
        print("Phép đo dung lượng lưu trữ thất bại.")
    print("===================================================")
