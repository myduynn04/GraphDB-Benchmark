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
NEO4J_URI = "neo4j://localhost:7687"  # Sử dụng neo4j:// cho bản online
NEO4J_USER = "neo4j"
NEO4J_PASS = "password"
NODE_COUNT = 262111  # Số node từ dữ liệu
REL_COUNT = 1234877  # Số relationship từ dữ liệu
CONTAINER_NAME = "neo4j-online"  # Container name cho bản online
NUM_RUNS = 5  # Số lần chạy mỗi truy vấn
WARMUP_RUNS = 2  # Số lần warm-up

# --- CÁC HÀM HỖ TRỢ ---

def run_command(command):
    """Chạy lệnh command line và trả về kết quả"""
    try:
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding='utf-8')
        return True, result.stdout
    except subprocess.CalledProcessError as e:
        print(f"[ERROR] Lệnh thất bại: {e}")
        return False, ""

def wait_for_neo4j(uri, user, password, timeout=60):
    """Chờ Neo4j online sẵn sàng"""
    start_time = time.perf_counter()
    print(f"[INFO] Đang kết nối tới Neo4j online tại {uri}...")
    while time.perf_counter() - start_time < timeout:
        try:
            with GraphDatabase.driver(uri, auth=(user, password)) as driver:
                driver.verify_connectivity()
                print("[INFO] Neo4j online đã sẵn sàng.")
                return time.perf_counter() - start_time
        except Exception as e:
            print(f"[DEBUG] Đang thử kết nối... {e}")
            time.sleep(2)
    raise TimeoutError("Không thể kết nối tới Neo4j online trong thời gian chờ.")

def monitor_docker_stats(container_name):
    """Giám sát tài nguyên Docker container"""
    try:
        command = ['docker', 'stats', '--no-stream', '--format', '{{json .}}', container_name]
        success, output = run_command(command)
        if success and output.strip():
            try:
                stats = json.loads(output)
                mem_usage = stats.get('MemUsage', 'N/A').split('/')[0].strip()
                
                # Chuyển đổi memory usage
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
            except (json.JSONDecodeError, ValueError) as e:
                print(f"[ERROR] Không thể parse JSON từ docker stats: {output}, Error: {e}")
                return None
        else:
            print("[ERROR] Không có output từ docker stats.")
            return None
    except Exception as e:
        print(f"[ERROR] Lỗi khi lấy docker stats: {e}")
        return None

def delta(a, b, k):
    """Tính delta giữa hai giá trị stats"""
    if a and b and isinstance(a.get(k), (int, float)) and isinstance(b.get(k), (int, float)):
        return b[k] - a[k]
    return None

def save_results(filename, results):
    """Lưu kết quả vào file JSON"""
    with open(filename, 'w', encoding='utf-8') as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    print(f"[INFO] Kết quả đã được lưu vào: {filename}")

def pick_random_id(session, node_label, id_field):
    """Chọn ID ngẫu nhiên từ database"""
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
    """Kiểm tra phiên bản GDS"""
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

def check_graph_projection(session, graph_name="benchGraph"):
    """Kiểm tra và tạo graph projection cho GDS"""
    try:
        def work_check(tx):
            result = tx.run("CALL gds.graph.list() YIELD graphName RETURN graphName")
            return [record["graphName"] for record in result]
        
        existing_graphs = session.execute_read(work_check)
        
        if graph_name not in existing_graphs:
            print(f"[INFO] Tạo graph projection '{graph_name}'...")
            def work_create(tx):
                tx.run(f"""
                    CALL gds.graph.project(
                        '{graph_name}',
                        'Product',
                        'BOUGHT_TOGETHER'
                    )
                """)
            session.execute_write(work_create)
            print(f"[INFO] Graph projection '{graph_name}' đã được tạo.")
        else:
            print(f"[INFO] Graph projection '{graph_name}' đã tồn tại.")
        return True
    except Exception as e:
        print(f"[ERROR] Không thể tạo graph projection: {e}")
        return False

# --- HÀM ĐO HIỆU NĂNG TRUY VẤN ---

def measure_query_performance_online(node_label="Product", id_field="id", rel_type="BOUGHT_TOGETHER"):
    """Đo hiệu năng truy vấn cho Neo4j online"""
    print("\n" + "="*60)
    print("  BẮT ĐẦU ĐO HIỆU NĂNG TRUY VẤN: NEO4J ONLINE")
    print("="*60)

    print("[INFO] Chờ Neo4j online sẵn sàng...")
    wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

    results = {
        "timestamp": time.strftime("%Y%m%d_%H%M%S"),
        "database": "neo4j_online",
        "node_count": NODE_COUNT,
        "relationship_count": REL_COUNT,
        "num_runs": NUM_RUNS,
        "warmup_runs": WARMUP_RUNS
    }

    try:
        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
            with driver.session(database="neo4j") as session:
                # Kiểm tra phiên bản GDS
                gds_version = check_gds_version(session)
                results["gds_version"] = gds_version
                gds_available = gds_version is not None

                # Tạo index cho tối ưu hóa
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
                results["test_node_ids"] = [random_id, random_id2]

                # Query 1: Single Node Lookup
                print("  - Query 1: Single Node Lookup...")
                query1_times = []
                query1_stats = []
                query1_accuracy = []
                
                def work_query1(tx, id):
                    result = tx.run(f"MATCH (p:{node_label} {{{id_field}: $id}}) RETURN p.{id_field} AS id", id=id)
                    rec = result.single()
                    return rec["id"] if rec else None
                
                # Warm-up
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query1, id=random_id)
                
                # Đo hiệu năng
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
                    print(f"    [Run {run+1}] Thời gian: {query1_time:.5f}s, Chính xác: {is_correct}")
                
                results["query1"] = {
                    "times": query1_times,
                    "avg_time": statistics.mean(query1_times),
                    "std_time": statistics.stdev(query1_times) if len(query1_times) > 1 else 0.0,
                    "min_time": min(query1_times),
                    "max_time": max(query1_times),
                    "accuracy_rate": sum(query1_accuracy) / len(query1_accuracy),
                    "stats": query1_stats
                }

                # Query 2: 1-hop Neighbors
                print("  - Query 2: 1-hop Neighbors...")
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
                
                # Warm-up
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query2, id=random_id)
                
                # Đo hiệu năng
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
                    print(f"    [Run {run+1}] Thời gian: {query2_time:.5f}s, Số hàng xóm: {len(neighbors)}")
                
                results["query2"] = {
                    "times": query2_times,
                    "avg_time": statistics.mean(query2_times),
                    "std_time": statistics.stdev(query2_times) if len(query2_times) > 1 else 0.0,
                    "min_time": min(query2_times),
                    "max_time": max(query2_times),
                    "accuracy_rate": sum(query2_accuracy) / len(query2_accuracy),
                    "avg_neighbors_count": statistics.mean(query2_counts),
                    "sample_neighbors": neighbors[:5] if neighbors else [],
                    "stats": query2_stats
                }

                # Query 3: 2-hop Neighbors (DISTINCT)
                print("  - Query 3: 2-hop Neighbors (DISTINCT)...")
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
                
                # Warm-up
                for _ in range(WARMUP_RUNS):
                    session.execute_read(work_query3, id=random_id)
                
                # Đo hiệu năng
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
                    print(f"    [Run {run+1}] Thời gian: {query3_time:.5f}s, Số hàng xóm 2-hop: {len(neighbors_2hop)}")
                
                results["query3"] = {
                    "times": query3_times,
                    "avg_time": statistics.mean(query3_times),
                    "std_time": statistics.stdev(query3_times) if len(query3_times) > 1 else 0.0,
                    "min_time": min(query3_times),
                    "max_time": max(query3_times),
                    "accuracy_rate": sum(query3_accuracy) / len(query3_accuracy),
                    "avg_neighbors_count": statistics.mean(query3_counts),
                    "sample_neighbors": neighbors_2hop[:5] if neighbors_2hop else [],
                    "stats": query3_stats
                }

                # Query 4: Shortest Path (GDS Dijkstra) - chỉ nếu GDS có sẵn
                if gds_available:
                    print("  - Query 4: Shortest Path (GDS Dijkstra)...")
                    
                    # Tạo graph projection
                    if check_graph_projection(session, "benchGraph"):
                        query4_times = []
                        query4_stats = []
                        query4_accuracy = []
                        
                        def work_query4(tx, source_id, target_id):
                            # Lấy node ID internal của Neo4j
                            source_result = tx.run(f"MATCH (p:{node_label} {{{id_field}: $id}}) RETURN id(p) AS nodeId", id=source_id)
                            target_result = tx.run(f"MATCH (p:{node_label} {{{id_field}: $id}}) RETURN id(p) AS nodeId", id=target_id)
                            
                            source_rec = source_result.single()
                            target_rec = target_result.single()
                            
                            if source_rec and target_rec:
                                source_node_id = source_rec["nodeId"]
                                target_node_id = target_rec["nodeId"]
                                
                                result = tx.run("""
                                    CALL gds.shortestPath.dijkstra.stream('benchGraph', {
                                        sourceNode: $sourceNode,
                                        targetNode: $targetNode
                                    })
                                    YIELD path
                                    RETURN path
                                """, sourceNode=source_node_id, targetNode=target_node_id)
                                
                                path_record = result.single()
                                return path_record["path"] if path_record else None
                            return None
                        
                        # Warm-up
                        for _ in range(WARMUP_RUNS):
                            try:
                                session.execute_read(work_query4, source_id=random_id, target_id=random_id2)
                            except:
                                pass
                        
                        # Đo hiệu năng
                        for run in range(NUM_RUNS):
                            stats_before = monitor_docker_stats(CONTAINER_NAME)
                            query4_start = time.perf_counter()
                            try:
                                path = session.execute_read(work_query4, source_id=random_id, target_id=random_id2)
                                query4_time = time.perf_counter() - query4_start
                                is_correct = path is not None
                            except Exception as e:
                                query4_time = time.perf_counter() - query4_start
                                is_correct = False
                                print(f"    [Run {run+1}] Lỗi: {e}")
                            
                            stats_after = monitor_docker_stats(CONTAINER_NAME)
                            
                            query4_times.append(query4_time)
                            query4_stats.append({
                                "before": stats_before,
                                "after": stats_after,
                                "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                                "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
                            })
                            query4_accuracy.append(is_correct)
                            print(f"    [Run {run+1}] Thời gian: {query4_time:.5f}s, Thành công: {is_correct}")
                        
                        results["query4"] = {
                            "times": query4_times,
                            "avg_time": statistics.mean(query4_times),
                            "std_time": statistics.stdev(query4_times) if len(query4_times) > 1 else 0.0,
                            "min_time": min(query4_times),
                            "max_time": max(query4_times),
                            "accuracy_rate": sum(query4_accuracy) / len(query4_accuracy),
                            "stats": query4_stats
                        }
                    else:
                        results["query4"] = {"error": "Không thể tạo graph projection"}
                else:
                    results["query4"] = {"error": "GDS không có sẵn"}

                # Query 5: PageRank (GDS) - chỉ nếu GDS có sẵn
                if gds_available:
                    print("  - Query 5: PageRank (GDS)...")
                    
                    if check_graph_projection(session, "benchGraph"):
                        query5_times = []
                        query5_stats = []
                        query5_accuracy = []
                        
                        def work_query5(tx):
                            result = tx.run("""
                                CALL gds.pageRank.stream('benchGraph')
                                YIELD nodeId, score
                                RETURN gds.util.asNode(nodeId).id AS id, score
                                ORDER BY score DESC
                                LIMIT 5
                            """)
                            return [(record["id"], record["score"]) for record in result]
                        
                        # Warm-up
                        for _ in range(WARMUP_RUNS):
                            try:
                                session.execute_read(work_query5)
                            except:
                                pass
                        
                        # Đo hiệu năng
                        for run in range(NUM_RUNS):
                            stats_before = monitor_docker_stats(CONTAINER_NAME)
                            query5_start = time.perf_counter()
                            try:
                                top_nodes = session.execute_read(work_query5)
                                query5_time = time.perf_counter() - query5_start
                                is_correct = len(top_nodes) == 5 and all(score > 0 for _, score in top_nodes)
                            except Exception as e:
                                query5_time = time.perf_counter() - query5_start
                                is_correct = False
                                top_nodes = []
                                print(f"    [Run {run+1}] Lỗi: {e}")
                            
                            stats_after = monitor_docker_stats(CONTAINER_NAME)
                            
                            query5_times.append(query5_time)
                            query5_stats.append({
                                "before": stats_before,
                                "after": stats_after,
                                "cpu_delta": delta(stats_before, stats_after, "cpu_percent"),
                                "mem_delta": delta(stats_before, stats_after, "mem_usage_mb")
                            })
                            query5_accuracy.append(is_correct)
                            print(f"    [Run {run+1}] Thời gian: {query5_time:.5f}s, Top nodes: {len(top_nodes)}")
                        
                        results["query5"] = {
                            "times": query5_times,
                            "avg_time": statistics.mean(query5_times),
                            "std_time": statistics.stdev(query5_times) if len(query5_times) > 1 else 0.0,
                            "min_time": min(query5_times),
                            "max_time": max(query5_times),
                            "accuracy_rate": sum(query5_accuracy) / len(query5_accuracy),
                            "sample_top_nodes": top_nodes[:3] if top_nodes else [],
                            "stats": query5_stats
                        }
                    else:
                        results["query5"] = {"error": "Không thể tạo graph projection"}
                else:
                    results["query5"] = {"error": "GDS không có sẵn"}

    except Exception as e:
        print(f"[ERROR] Lỗi trong quá trình đo hiệu năng: {e}")
        results["error"] = str(e)

    return results

def main():
    """Hàm chính"""
    print("Neo4j Online Performance Benchmark")
    print("=" * 60)
    
    # Đo hiệu năng truy vấn
    results = measure_query_performance_online()
    
    # Lưu kết quả
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    filename = os.path.join(PROJECT_ROOT, f"neo4j_online_performance_{timestamp}.json")
    save_results(filename, results)
    
    # In tóm tắt kết quả
    print("\n" + "="*60)
    print("TÓM TẮT KẾT QUẢ HIỆU NĂNG")
    print("="*60)
    
    for query_name in ["query1", "query2", "query3", "query4", "query5"]:
        if query_name in results and "avg_time" in results[query_name]:
            avg_time = results[query_name]["avg_time"]
            accuracy = results[query_name]["accuracy_rate"]
            print(f"{query_name.upper()}: {avg_time:.5f}s (accuracy: {accuracy:.2%})")
        elif query_name in results and "error" in results[query_name]:
            print(f"{query_name.upper()}: {results[query_name]['error']}")
    
    print(f"\nKết quả chi tiết đã được lưu vào: {filename}")

if __name__ == "__main__":
    main()
