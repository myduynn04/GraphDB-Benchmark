import os
import time
import json
import random
import subprocess
import statistics
import math
from neo4j import GraphDatabase

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "password"
NODE_COUNT = 262111  # Số node từ dữ liệu
REL_COUNT = 1234877  # Số relationship từ dữ liệu
CONTAINER_NAME = "neo4j-storage-check-20250809_111223"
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

def pick_random_id(session, node_label, id_field):
    def work(tx):
        result = tx.run(f"""
            MATCH (p:{node_label})
            WITH p, rand() AS r
            RETURN p.{id_field} AS id
            ORDER BY r LIMIT 1
        """)
        rec = result.single()
        return rec["id"] if rec else None
    return session.execute_read(work)

def check_gds_version(session):
    try:
        def work(tx):
            result = tx.run("CALL gds.version() YIELD version RETURN version")
            return result.single()["version"]
        version = session.execute_read(work)
        print(f"[INFO] Phiên bản GDS: {version}")
        return version
    except:
        try:
            def work(tx):
                result = tx.run("CALL gds.version() YIELD gdsVersion RETURN gdsVersion")
                return result.single()["gdsVersion"]
            version = session.execute_read(work)
            print(f"[INFO] Phiên bản GDS: {version}")
            return version
        except Exception as e:
            print(f"[ERROR] Không thể lấy phiên bản GDS: {e}")
            return None

def diagnose_gds(session):
    """Collect basic diagnostics about GDS availability."""
    diag = {}
    try:
        def count_proc(tx):
            q = (
                "CALL dbms.procedures() YIELD name "
                "WHERE name STARTS WITH 'gds.' RETURN count(*) AS cnt"
            )
            return tx.run(q).single()["cnt"]
        cnt = session.execute_read(count_proc)
        diag["gds_procedures_count"] = int(cnt)
        if cnt:
            def sample_proc(tx):
                q = (
                    "CALL dbms.procedures() YIELD name "
                    "WHERE name STARTS WITH 'gds.' RETURN collect(name)[0..5] AS samples"
                )
                return tx.run(q).single()["samples"]
            diag["gds_procedures_samples"] = session.execute_read(sample_proc)
    except Exception as e:
        diag["procedures_error"] = str(e)

    try:
        def comps(tx):
            q = "CALL dbms.components() YIELD name, versions RETURN name, versions"
            return [dict(r) for r in tx.run(q)]
        diag["dbms_components"] = session.execute_read(comps)
    except Exception as e:
        diag["components_error"] = str(e)
    return diag

# --- HÀM ĐO HIỆU NĂNG TRUY VẤN ---

def measure_query_performance(node_label="Product", id_field="id", rel_type="BOUGHT_TOGETHER"):
    print("\n" + "="*50)
    print("  BẮT ĐẦU ĐO HIỆU NĂNG TRUY VẤN: NEO4J")
    print("="*50)

    print("[INFO] Chờ Neo4j sẵn sàng...")
    wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

    results = {}
    try:
        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
            with driver.session(database="neo4j") as session:
                # Kiểm tra phiên bản GDS
                gds_version = check_gds_version(session)
                results["gds_version"] = gds_version
                gds_available = gds_version is not None
                if not gds_available:
                    diag = diagnose_gds(session)
                    results["gds_diagnostics"] = diag
                    print("[DIAG] GDS không khả dụng. Chẩn đoán:")
                    if diag.get("gds_procedures_count", 0) == 0:
                        print("  - Không tìm thấy thủ tục gds.*. Có thể plugin GDS chưa được cài đặt hoặc chưa bật.")
                    if "procedures_error" in diag:
                        print(f"  - Lỗi khi liệt kê procedures: {diag['procedures_error']}")
                    if "components_error" in diag:
                        print(f"  - Lỗi khi gọi dbms.components(): {diag['components_error']}")
                    print("  - Hướng dẫn nhanh (Docker image neo4j:5.x):")
                    print("    * Chạy container với biến môi trường:")
                    print("      NEO4JLABS_PLUGINS='[\"apoc\", \"gds\"]'")
                    print("      NEO4J_dbms_security_procedures_unrestricted=gds.*")
                    print("      NEO4J_dbms_security_procedures_allowlist=gds.*")
                    print("    * Sau đó restart lại container.")

                # Đảm bảo index tồn tại để tối ưu Query 1
                print("[INFO] Tạo index cho id nếu chưa có...")
                def work_index(tx):
                    tx.run(f"CREATE INDEX product_id_index IF NOT EXISTS FOR (p:{node_label}) ON (p.{id_field})")
                session.execute_write(work_index)
                print("[INFO] Index đã được kiểm tra/tạo.")

                # Chọn ID ngẫu nhiên
                random_id = pick_random_id(session, node_label, id_field)
                random_id2 = pick_random_id(session, node_label, id_field)
                while random_id2 == random_id:
                    random_id2 = pick_random_id(session, node_label, id_field)
                print(f"[INFO] ID ngẫu nhiên: random_id={random_id}, random_id2={random_id2}")

                # Query 1: Tìm một sản phẩm theo id
                print("  - Query 1: Tìm một sản phẩm theo ID...")
                query1_times = []
                query1_stats = []
                query1_accuracy = []
                def work_query1(tx, id):
                    result = tx.run(f"MATCH (p:{node_label} {{{id_field}: $id}}) RETURN p.{id_field} AS id", id=id)
                    rec = result.single()
                    return rec["id"] if rec else None
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query1, id=random_id)
                for run in range(NUM_RUNS):
                    stats_before = monitor_docker_stats(CONTAINER_NAME)
                    query1_start = time.perf_counter()
                    node_id = session.execute_read(work_query1, id=random_id)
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
                def work_query2(tx, id):
                    result = tx.run(f"""
                        MATCH (p1:{node_label} {{{id_field}: $id}})-[:{rel_type}]->(p2:{node_label})
                        RETURN p2.{id_field} AS id
                    """, id=id)
                    return [record["id"] for record in result]
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query2, id=random_id)
                for run in range(NUM_RUNS):
                    stats_before = monitor_docker_stats(CONTAINER_NAME)
                    query2_start = time.perf_counter()
                    neighbors = session.execute_read(work_query2, id=random_id)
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
                def work_query3(tx, id):
                    result = tx.run(f"""
                        MATCH (p1:{node_label} {{{id_field}: $id}})-[:{rel_type}]->(:{node_label})-[:{rel_type}]->(p3:{node_label})
                        WHERE p3.{id_field} <> $id
                        RETURN DISTINCT p3.{id_field} AS id
                    """, id=id)
                    return [record["id"] for record in result]
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query3, id=random_id)
                for run in range(NUM_RUNS):
                    stats_before = monitor_docker_stats(CONTAINER_NAME)
                    query3_start = time.perf_counter()
                    neighbors_2hop = session.execute_read(work_query3, id=random_id)
                    query3_time = time.perf_counter() - query3_start
                    stats_after = monitor_docker_stats(CONTAINER_NAME)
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
                    # Tạo graph chung cho Query 4 và 5
                    print("[INFO] Tạo graph chung cho GDS...")
                    def work_project(tx):
                        tx.run(f"""
                            CALL gds.graph.project(
                                'benchGraph',
                                '{node_label}',
                                '{rel_type}',
                                {{relationshipProperties: null}}
                            )
                        """)
                    project_start = time.perf_counter()
                    session.execute_write(work_project)
                    project_time = time.perf_counter() - project_start
                    results["gds_project_time"] = project_time
                    print(f"[INFO] Thời gian project graph: {project_time:.4f} giây")

                    # Query 4: Tìm đường đi ngắn nhất
                    print("  - Query 4: Tìm đường đi ngắn nhất...")
                    query4_times = []
                    query4_stats = []
                    query4_accuracy = []
                    query4_path_lengths = []
                    def work_query4(tx, id1, id2):
                        result = tx.run(f"""
                            MATCH (p1:{node_label} {{{id_field}: $id1}}), (p2:{node_label} {{{id_field}: $id2}})
                            CALL gds.shortestPath.dijkstra.stream('benchGraph', {{
                                sourceNode: p1,
                                targetNode: p2
                            }})
                            YIELD path
                            RETURN [node in nodes(path) | node.{id_field}] AS path, length(path) AS path_length
                        """, id1=id1, id2=id2)
                        rec = result.single()
                        return (rec["path"], rec["path_length"]) if rec else ([], 0)
                    for _ in range(WARMUP_RUNS):
                        session.execute_read(work_query4, id1=random_id, id2=random_id2)
                    for run in range(NUM_RUNS):
                        stats_before = monitor_docker_stats(CONTAINER_NAME)
                        query4_start = time.perf_counter()
                        path, path_length = session.execute_read(work_query4, id1=random_id, id2=random_id2)
                        query4_time = time.perf_counter() - query4_start
                        stats_after = monitor_docker_stats(CONTAINER_NAME)
                        is_correct = (not path or (path[0] == random_id and path[-1] == random_id2 and len(path) == len(set(path))))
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
                    def work_query5(tx):
                        result = tx.run(f"""
                            CALL gds.pageRank.stream('benchGraph')
                            YIELD nodeId, score
                            RETURN gds.util.asNode(nodeId).{id_field} AS id, score
                            ORDER BY score DESC
                            LIMIT 5
                        """)
                        return [(record["id"], record["score"]) for record in result]
                    for _ in range(WARMUP_RUNS):
                        session.execute_read(work_query5)
                    for run in range(NUM_RUNS):
                        stats_before = monitor_docker_stats(CONTAINER_NAME)
                        query5_start = time.perf_counter()
                        top_products = session.execute_read(work_query5)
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

                    # Xóa graph chung
                    print("[INFO] Xóa graph chung...")
                    def work_drop(tx):
                        tx.run("CALL gds.graph.drop('benchGraph', false) YIELD graphName")
                    session.execute_write(work_drop)
                else:
                    print("[WARNING] GDS không khả dụng. Bỏ qua Query 4 và Query 5.")
                    results["query4_skipped"] = "GDS not available"
                    results["query5_skipped"] = "GDS not available"

        # Lưu kết quả
        save_results(os.path.join(PROJECT_ROOT, f"neo4j_query_performance_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        print("\n--------------------------------------------------")
        print(f"[KẾT QUẢ] Tổng kết hiệu năng truy vấn:")
        print(f"  GDS Version: {results['gds_version'] if results['gds_version'] else 'N/A'}")
        if "gds_project_time" in results:
            print(f"  GDS Project Time: {results['gds_project_time']:.4f} giây")
        print(f"  Query 1 (Single Node Lookup): Avg Time: {results['query1_avg_time']:.4f} giây, Std: {results['query1_std_time']:.4f}, Accuracy Rate: {results['query1_accuracy_rate']:.2%}")
        print(f"  Query 2 (1-hop Neighbors): Avg Time: {results['query2_avg_time']:.4f} giây, Std: {results['query2_std_time']:.4f}, Accuracy Rate: {results['query2_accuracy_rate']:.2%}, Avg Neighbors: {results['query2_avg_neighbors_count']:.2f}")
        print(f"  Query 3 (2-hop Neighbors): Avg Time: {results['query3_avg_time']:.4f} giây, Std: {results['query3_std_time']:.4f}, Accuracy Rate: {results['query3_accuracy_rate']:.2%}, Avg Neighbors: {results['query3_avg_neighbors_2hop_count']:.2f}")
        if gds_available:
            print(f"  Query 4 (Shortest Path): Avg Time: {results['query4_avg_time']:.4f} giây, Std: {results['query4_std_time']:.4f}, Accuracy Rate: {results['query4_accuracy_rate']:.2%}, Avg Path Length: {results['query4_avg_path_length']:.2f}")
            print(f"  Query 5 (PageRank): Avg Time: {results['query5_avg_time']:.4f} giây, Std: {results['query5_std_time']:.4f}, Accuracy Rate: {results['query5_accuracy_rate']:.2%}")
        else:
            print("  Query 4 (Shortest Path): Bỏ qua do GDS không khả dụng.")
            print("  Query 5 (PageRank): Bỏ qua do GDS không khả dụng.")
        print("--------------------------------------------------")

    except Exception as e:
        print(f"[LỖI] Quá trình đo hiệu năng truy vấn thất bại: {e}")
        results["error"] = str(e)
        save_results(os.path.join(PROJECT_ROOT, f"neo4j_query_performance_error_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

# --- HÀM CHÍNH ---

if __name__ == "__main__":
    print("Bắt đầu đo hiệu năng truy vấn, phần cứng và độ chính xác cho Neo4j...")
    measure_query_performance()