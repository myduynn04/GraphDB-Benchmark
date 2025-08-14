import os
import time
import json
import random
import subprocess
import statistics
import math
import pyTigerGraph as tigergraph

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
TIGERGRAPH_HOST = "http://localhost"
TIGERGRAPH_GRAPH = "MyGraph"  # Giả sử graph name giống database name trong Neo4j
TIGERGRAPH_USER = "tigergraph"
TIGERGRAPH_PASS = "tigergraph"
NODE_COUNT = 262111  # Số node từ dữ liệu
REL_COUNT = 1234877  # Số relationship từ dữ liệu
CONTAINER_NAME = "tigergraph-storage-check"
NUM_RUNS = 5  # Số lần chạy mỗi truy vấn
WARMUP_RUNS = 1  # Số lần warm-up

# --- CÁC HÀM HỖ TRỢ ---

def run_command(command):
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding='utf-8')
        return True, result.stdout
    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Lệnh thất bại: {e}")
        return False, ""

def wait_for_tigergraph(host, graph, user, password, timeout=60):
    conn = tigergraph.TigerGraphConnection(host=host, graphname=graph, username=user, password=password)
    start_time = time.perf_counter()
    while time.perf_counter() - start_time < timeout:
        try:
            ping_res = conn.ping()
            if not ping_res.get("error", True):
                print("[INFO] TigerGraph đã sẵn sàng.")
                return conn, time.perf_counter() - start_time
        except:
            time.sleep(1)
    raise TimeoutError("Không thể kết nối tới TigerGraph trong thời gian chờ.")

def monitor_docker_stats(container_name):
    try:
        command = ['docker', 'stats', '--no-stream', '--format', '{{json .}}', container_name]
        success, output = run_command(command)
        if success and output.strip():
            try:
                stats = json.loads(output)
                mem_usage = stats.get('MemUsage', 'N/A').split('/')[0].strip()
                if 'MiB' in mem_usage:
                    mem_usage_mb = float(mem_usage.replace('MiB', '')) * 1.048576
                elif 'GiB' in mem_usage:
                    mem_usage_mb = float(mem_usage.replace('GiB', '')) * 1024
                else:
                    mem_usage_mb = 'N/A'
                return {
                    "cpu_percent": float(stats.get('CPUPerc', '0.0').strip('%')),
                    "mem_usage_mb": mem_usage_mb
                }
            except (json.JSONDecodeError, ValueError):
                print(f"[ERROR] Không thể parse JSON từ docker stats: {output}")
                return None
        else:
            print("[ERROR] Không có output từ docker stats.")
            return None
    except Exception as e:
        print(f"[ERROR] Lỗi khi lấy docker stats: {e}")
        return None

def delta(a, b, k):
    if a and b and isinstance(a.get(k), (int, float)) and isinstance(b.get(k), (int, float)):
        return b[k] - a[k]
    return None

def save_results(filename, results):
    with open(filename, 'w') as f:
        json.dump(results, f, indent=2)
    print(f"[INFO] Kết quả đã được lưu vào: {filename}")

def pick_random_id(conn, node_label):
    all_vertices = conn.getVertices(node_label, select="", limit=None)
    all_ids = [v["v_id"] for v in all_vertices]
    return random.choice(all_ids)

def check_gds_version(conn):
    try:
        version = conn.getVer()
        print(f"[INFO] Phiên bản TigerGraph: {version}")
        return version
    except Exception as e:
        print(f"[ERROR] Không thể lấy phiên bản TigerGraph: {e}")
        return None

# --- HÀM ĐO HIỆU NĂNG TRUY VẤN ---

def measure_query_performance(node_label="Product", rel_type="CO_PURCHASED"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU ĐO HIỆU NĂNG TRUY VẤN: TIGERGRAPH")
    print("="*50)
    
    print("[INFO] Chờ TigerGraph sẵn sàng...")
    conn, _ = wait_for_tigergraph(TIGERGRAPH_HOST, TIGERGRAPH_GRAPH, TIGERGRAPH_USER, TIGERGRAPH_PASS)
    results = {}
    
    try:
        # Kiểm tra phiên bản
        gds_version = check_gds_version(conn)
        results["gds_version"] = gds_version
        gds_available = gds_version is not None

        # Chọn ID ngẫu nhiên
        random_id = pick_random_id(conn, node_label)
        random_id2 = pick_random_id(conn, node_label)
        while random_id2 == random_id:
            random_id2 = pick_random_id(conn, node_label)
        print(f"[INFO] ID ngẫu nhiên: random_id={random_id}, random_id2={random_id2}")

        # Query 1: Tìm một sản phẩm theo id
        print("  - Query 1: Tìm một sản phẩm theo ID...")
        query1_times = []
        query1_stats = []
        query1_accuracy = []
        def work_query1(id):
            res = conn.getVerticesById(node_label, id)
            return res[0]["v_id"] if res else None
        for _ in range(WARMUP_RUNS):
            work_query1(random_id)
        for run in range(NUM_RUNS):
            stats_before = monitor_docker_stats(CONTAINER_NAME)
            query1_start = time.perf_counter()
            node_id = work_query1(random_id)
            query1_time = time.perf_counter() - query1_start
            stats_after = monitor_docker_stats(CONTAINER_NAME)
            is_correct = node_id == random_id if node_id is not None else False
            query1_times.append(query1_time)
            query1_stats.append({
                "before": stats_before,
                "after": stats_after,
                "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
            })
            query1_accuracy.append(is_correct)
            print(f"    [Run {run+1}] Thời gian: {query1_time:.4f} giây, Chính xác: {is_correct}, CPU: {stats_after.get('cpu_percent') if stats_after else 'N/A'}, RAM: {stats_after.get('mem_usage_mb') if stats_after else 'N/A'}")
        results["query1_times"] = query1_times
        results["query1_avg_time"] = statistics.mean(query1_times)
        results["query1_std_time"] = statistics.stdev(query1_times) if len(query1_times) > 1 else 0.0
        results["query1_accuracy_rate"] = sum(query1_accuracy) / len(query1_accuracy)
        results["query1_stats"] = query1_stats
        results["query1_result"] = random_id if query1_accuracy[-1] else None

        # Query 2: Tìm hàng xóm bậc 1
        print("  - Query 2: Tìm hàng xóm bậc 1...")
        query2_times = []
        query2_stats = []
        query2_accuracy = []
        query2_counts = []
        def work_query2(id):
            edges = conn.getEdges(node_label, id, rel_type)
            return [e["to_id"] for e in edges]
        for _ in range(WARMUP_RUNS):
            work_query2(random_id)
        for run in range(NUM_RUNS):
            stats_before = monitor_docker_stats(CONTAINER_NAME)
            query2_start = time.perf_counter()
            neighbors = work_query2(random_id)
            query2_time = time.perf_counter() - query2_start
            stats_after = monitor_docker_stats(CONTAINER_NAME)
            is_correct = (random_id not in neighbors and
                         len(neighbors) == len(set(neighbors)) and
                         len(neighbors) <= REL_COUNT)
            query2_times.append(query2_time)
            query2_stats.append({
                "before": stats_before,
                "after": stats_after,
                "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
            })
            query2_accuracy.append(is_correct)
            query2_counts.append(len(neighbors))
            print(f"    [Run {run+1}] Thời gian: {query2_time:.4f} giây, Số hàng xóm: {len(neighbors)}, Chính xác: {is_correct}, CPU: {stats_after.get('cpu_percent') if stats_after else 'N/A'}, RAM: {stats_after.get('mem_usage_mb') if stats_after else 'N/A'}")
        results["query2_times"] = query2_times
        results["query2_avg_time"] = statistics.mean(query2_times)
        results["query2_std_time"] = statistics.stdev(query2_times) if len(query2_times) > 1 else 0.0
        results["query2_accuracy_rate"] = sum(query2_accuracy) / len(query2_accuracy)
        results["query2_avg_neighbors_count"] = statistics.mean(query2_counts)
        results["query2_sample_neighbors"] = neighbors[:5]
        results["query2_stats"] = query2_stats

        # Query 3: Tìm hàng xóm bậc 2
        print("  - Query 3: Tìm hàng xóm bậc 2...")
        query3_times = []
        query3_stats = []
        query3_accuracy = []
        query3_counts = []
        query_text3 = f"""
INTERPRET QUERY (int pid) FOR GRAPH {TIGERGRAPH_GRAPH} {{
    SetAccum<VERTEX> @@hop2_set;
    start = SELECT s FROM {node_label}:s WHERE s.productId == pid;
    hop1 = SELECT t FROM start:s -({rel_type}>)- {node_label}:t;
    hop2 = SELECT u FROM hop1:h -({rel_type}>)- {node_label}:u 
           WHERE u.productId != pid
           POST-ACCUM @@hop2_set += u;
    PRINT @@hop2_set;
}}
        """
        def work_query3(id):
            res = conn.runInterpretedQuery(query_text3, {"pid": id})
            hop2_set = res[0]["@@hop2_set"]
            return hop2_set
        for _ in range(WARMUP_RUNS):
            work_query3(random_id)
        for run in range(NUM_RUNS):
            stats_before = monitor_docker_stats(CONTAINER_NAME)
            query3_start = time.perf_counter()
            neighbors_2hop = work_query3(random_id)
            query3_time = time.perf_counter() - query3_start
            stats_after = monitor_docker_stats(CONTAINER_NAME)
            print(neighbors_2hop)
            is_correct = (random_id not in neighbors_2hop and
                         len(neighbors_2hop) == len(set(neighbors_2hop)) and
                         len(neighbors_2hop) <= NODE_COUNT)
            query3_times.append(query3_time)
            query3_stats.append({
                "before": stats_before,
                "after": stats_after,
                "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
            })
            query3_accuracy.append(is_correct)
            query3_counts.append(len(neighbors_2hop))
            print(f"    [Run {run+1}] Thời gian: {query3_time:.4f} giây, Số hàng xóm bậc 2: {len(neighbors_2hop)}, Chính xác: {is_correct}, CPU: {stats_after.get('cpu_percent') if stats_after else 'N/A'}, RAM: {stats_after.get('mem_usage_mb') if stats_after else 'N/A'}")
        results["query3_times"] = query3_times
        results["query3_avg_time"] = statistics.mean(query3_times)
        results["query3_std_time"] = statistics.stdev(query3_times) if len(query3_times) > 1 else 0.0
        results["query3_accuracy_rate"] = sum(query3_accuracy) / len(query3_accuracy)
        results["query3_avg_neighbors_2hop_count"] = statistics.mean(query3_counts)
        results["query3_sample_neighbors_2hop"] = neighbors_2hop[:5]
        results["query3_stats"] = query3_stats

        if gds_available:
            # Query 4: Tìm đường đi ngắn nhất
            print("  - Query 4: Tìm đường đi ngắn nhất...")
            query4_times = []
            query4_stats = []
            query4_accuracy = []
            query4_path_lengths = []
            def work_query4(id1, id2):
                res = conn.shortestPath([ (node_label, id1) ], [ (node_label, id2) ], maxLength=10)
                edges = res[0]['edges']
                vertices = res[0]['vertices']
                ids = [v['v_id'] for v in vertices]
                path = [(e['from_id'], e['to_id']) for e in edges]
                return ids, path, len(edges) - 1
            for _ in range(WARMUP_RUNS):
                work_query4('0', '15')
            for run in range(NUM_RUNS):
                stats_before = monitor_docker_stats(CONTAINER_NAME)
                query4_start = time.perf_counter()
                ids, path, path_length = work_query4(random_id, random_id2)
                query4_time = time.perf_counter() - query4_start
                stats_after = monitor_docker_stats(CONTAINER_NAME)
                is_correct = (not path or (random_id in ids and random_id2 in ids and len(path) == len(set(path))))
                query4_times.append(query4_time)
                query4_stats.append({
                    "before": stats_before,
                    "after": stats_after,
                    "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                    "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
                })
                query4_accuracy.append(is_correct)
                query4_path_lengths.append(path_length)
                print(f"    [Run {run+1}] Thời gian: {query4_time:.4f} giây, Đường đi: {path} (độ dài: {path_length}), Chính xác: {is_correct}, CPU: {stats_after.get('cpu_percent') if stats_after else 'N/A'}, RAM: {stats_after.get('mem_usage_mb') if stats_after else 'N/A'}")
            results["query4_times"] = query4_times
            results["query4_avg_time"] = statistics.mean(query4_times)
            results["query4_std_time"] = statistics.stdev(query4_times) if len(query4_times) > 1 else 0.0
            results["query4_accuracy_rate"] = sum(query4_accuracy) / len(query4_accuracy)
            results["query4_avg_path_length"] = statistics.mean(query4_path_lengths) if query4_path_lengths else 0
            results["query4_path"] = path
            results["query4_stats"] = query4_stats

            # Query 5: Chạy thuật toán PageRank
            print("  - Query 5: Chạy thuật toán PageRank...")
            query5_times = []
            query5_stats = []
            query5_accuracy = []
            
            def work_query5():
                params = {
                    "v_type": node_label,
                    "e_type": rel_type,
                    "reverse_e_type": rel_type,  # Giả sử undirected
                    "max_change": 0.001,
                    "max_iter": 25,
                    "damping": 0.85,
                    "top_k": 5,
                    "print_accum": True,
                    "result_attr": "",
                    "file_path": ""
                }
                result = conn.runInstalledQuery("tg_pagerank", params)
                top_scores = result[0].get("@@top_scores_heap", [])
                return [(d["Vertex_ID"], d["score"]) for d in top_scores]

            
            for _ in range(WARMUP_RUNS):
                work_query5()
            for run in range(NUM_RUNS):
                stats_before = monitor_docker_stats(CONTAINER_NAME)
                query5_start = time.perf_counter()
                top_products = work_query5()
                query5_time = time.perf_counter() - query5_start
                stats_after = monitor_docker_stats(CONTAINER_NAME)
                is_correct = (len(top_products) == 5 and
                             all(id is not None and isinstance(score, (int, float)) and not math.isnan(score)
                                 for id, score in top_products))
                query5_times.append(query5_time)
                query5_stats.append({
                    "before": stats_before,
                    "after": stats_after,
                    "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                    "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
                })
                query5_accuracy.append(is_correct)
                print(f"    [Run {run+1}] Thời gian: {query5_time:.4f} giây, Top 5 sản phẩm: {top_products}, Chính xác: {is_correct}, CPU: {stats_after.get('cpu_percent') if stats_after else 'N/A'}, RAM: {stats_after.get('mem_usage_mb') if stats_after else 'N/A'}")
            results["query5_times"] = query5_times
            results["query5_avg_time"] = statistics.mean(query5_times)
            results["query5_std_time"] = statistics.stdev(query5_times) if len(query5_times) > 1 else 0.0
            results["query5_accuracy_rate"] = sum(query5_accuracy) / len(query5_accuracy)
            results["query5_top_products"] = top_products
            results["query5_stats"] = query5_stats
        else:
            print("[WARNING] Không khả dụng. Bỏ qua Query 4 và Query 5.")
            results["query4_skipped"] = "Not available"
            results["query5_skipped"] = "Not available"

        # Lưu kết quả
        save_results(os.path.join(PROJECT_ROOT, f"tigergraph_query_performance_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Tổng kết hiệu năng truy vấn:")
        print(f"  Version: {results['gds_version'] if results['gds_version'] else 'N/A'}")
        print(f"  Query 1 (Single Node Lookup): Avg Time: {results['query1_avg_time']:.4f} giây, Std: {results['query1_std_time']:.4f}, Accuracy Rate: {results['query1_accuracy_rate']:.2%}")
        print(f"  Query 2 (1-hop Neighbors): Avg Time: {results['query2_avg_time']:.4f} giây, Std: {results['query2_std_time']:.4f}, Accuracy Rate: {results['query2_accuracy_rate']:.2%}, Avg Neighbors: {results['query2_avg_neighbors_count']:.2f}")
        print(f"  Query 3 (2-hop Neighbors): Avg Time: {results['query3_avg_time']:.4f} giây, Std: {results['query3_std_time']:.4f}, Accuracy Rate: {results['query3_accuracy_rate']:.2%}, Avg Neighbors: {results['query3_avg_neighbors_2hop_count']:.2f}")
        if gds_available:
            print(f"  Query 4 (Shortest Path): Avg Time: {results['query4_avg_time']:.4f} giây, Std: {results['query4_std_time']:.4f}, Accuracy Rate: {results['query4_accuracy_rate']:.2%}, Avg Path Length: {results['query4_avg_path_length']:.2f}")
            print(f"  Query 5 (PageRank): Avg Time: {results['query5_avg_time']:.4f} giây, Std: {results['query5_std_time']:.4f}, Accuracy Rate: {results['query5_accuracy_rate']:.2%}")
        else:
            print("  Query 4 (Shortest Path): Bỏ qua do không khả dụng.")
            print("  Query 5 (PageRank): Bỏ qua do không khả dụng.")
        print("--------------------------------------------------")

    except Exception as e:
        print(f"[LỖI] Quá trình đo hiệu năng truy vấn thất bại: {e}")
        results["error"] = str(e)
        save_results(os.path.join(PROJECT_ROOT, f"tigergraph_query_performance_error_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

# --- HÀM CHÍNH ---

if __name__ == "__main__":
    print("Bắt đầu đo hiệu năng truy vấn, phần cứng và độ chính xác cho TigerGraph...")
    measure_query_performance()