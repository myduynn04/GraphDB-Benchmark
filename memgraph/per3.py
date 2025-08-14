import time
import random
import statistics
from neo4j import GraphDatabase
import json
from typing import List, Dict, Any

class MemgraphBenchmark:
    def __init__(self, uri: str = "bolt://localhost:7687", user: str = "", password: str = ""):
        """
        Khởi tạo kết nối đến Memgraph
        """
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.results = {}
        
    def close(self):
        """Đóng kết nối"""
        self.driver.close()
    
    def get_random_product_ids(self, count: int = 10) -> List[str]:
        """Lấy danh sách ID sản phẩm ngẫu nhiên để test"""
        query = "MATCH (p:Product) RETURN p.productId LIMIT $limit"
        with self.driver.session() as session:
            result = session.run(query, limit=count * 2)  # Lấy nhiều hơn để có lựa chọn
            product_ids = [record["p.productId"] for record in result]
            return random.sample(product_ids, min(count, len(product_ids)))
    
    def measure_query_time(self, query: str, parameters: Dict[str, Any] = None, iterations: int = 5) -> Dict[str, float]:
        """
        Đo thời gian thực thi của một truy vấn
        """
        times = []
        
        for _ in range(iterations):
            start_time = time.time()
            
            with self.driver.session() as session:
                result = session.run(query, parameters or {})
                # Consume all results để đảm bảo query được thực thi hoàn toàn
                records = list(result)
                record_count = len(records)
            
            end_time = time.time()
            execution_time = (end_time - start_time) * 1000  # Convert to milliseconds
            times.append(execution_time)
        
        return {
            "avg_time_ms": statistics.mean(times),
            "min_time_ms": min(times),
            "max_time_ms": max(times),
            "median_time_ms": statistics.median(times),
            "std_dev_ms": statistics.stdev(times) if len(times) > 1 else 0,
            "record_count": record_count,
            "iterations": iterations
        }
    
    def benchmark_single_node_lookup(self, product_ids: List[str]) -> Dict[str, Any]:
        """
        Query 1: Tìm một nút (Single Node Lookup)
        Tìm một sản phẩm theo ID
        """
        print("Đang chạy benchmark: Single Node Lookup...")
        
        query = "MATCH (p:Product {productId: $productId}) RETURN p"
        
        all_results = []
        individual_times = []
        
        for i, product_id in enumerate(product_ids):
            print(f"  Test {i+1}/{len(product_ids)}: ProductID = {product_id}")
            result = self.measure_query_time(query, {"productId": product_id})
            all_results.append(result)
            individual_times.append({
                "product_id": product_id,
                "avg_time_ms": result["avg_time_ms"],
                "min_time_ms": result["min_time_ms"],
                "max_time_ms": result["max_time_ms"],
                "iterations": result["iterations"]
            })
            print(f"    Thời gian trung bình: {result['avg_time_ms']:.2f} ms")
        
        # Tính trung bình của tất cả các test
        avg_results = {
            "avg_time_ms": statistics.mean([r["avg_time_ms"] for r in all_results]),
            "min_time_ms": min([r["min_time_ms"] for r in all_results]),
            "max_time_ms": max([r["max_time_ms"] for r in all_results]),
            "median_time_ms": statistics.median([r["avg_time_ms"] for r in all_results]),
            "total_tests": len(all_results),
            "individual_results": individual_times
        }
        
        return avg_results
    
    def benchmark_1hop_neighbors(self, product_ids: List[str]) -> Dict[str, Any]:
        """
        Query 2: Tìm hàng xóm bậc 1 (1-hop Neighbors)
        Tìm tất cả sản phẩm được mua cùng với một sản phẩm X
        """
        print("Đang chạy benchmark: 1-hop Neighbors...")
        
        query = """
        MATCH (p:Product {productId: $productId})-[:BOUGHT_TOGETHER]-(related:Product)
        RETURN related.productId
        """
        
        all_results = []
        individual_times = []
        
        for i, product_id in enumerate(product_ids):
            print(f"  Test {i+1}/{len(product_ids)}: ProductID = {product_id}")
            result = self.measure_query_time(query, {"productId": product_id})
            all_results.append(result)
            individual_times.append({
                "product_id": product_id,
                "avg_time_ms": result["avg_time_ms"],
                "min_time_ms": result["min_time_ms"],
                "max_time_ms": result["max_time_ms"],
                "record_count": result["record_count"],
                "iterations": result["iterations"]
            })
            print(f"    Thời gian trung bình: {result['avg_time_ms']:.2f} ms, Tìm thấy: {result['record_count']} sản phẩm")
        
        avg_results = {
            "avg_time_ms": statistics.mean([r["avg_time_ms"] for r in all_results]),
            "min_time_ms": min([r["min_time_ms"] for r in all_results]),
            "max_time_ms": max([r["max_time_ms"] for r in all_results]),
            "median_time_ms": statistics.median([r["avg_time_ms"] for r in all_results]),
            "avg_record_count": statistics.mean([r["record_count"] for r in all_results]),
            "total_tests": len(all_results),
            "individual_results": individual_times
        }
        
        return avg_results
    
    def benchmark_2hop_neighbors(self, product_ids: List[str]) -> Dict[str, Any]:
        """
        Query 3: Tìm hàng xóm bậc 2 (2-hop Neighbors)
        Tìm "bạn của bạn" - sản phẩm được mua cùng với những sản phẩm đã được mua cùng sản phẩm X
        """
        print("Đang chạy benchmark: 2-hop Neighbors...")
        
        query = """
        MATCH (p:Product {productId: $productId})-[:BOUGHT_TOGETHER]-(:Product)-[:BOUGHT_TOGETHER]-(related:Product)
        WHERE p <> related
        RETURN DISTINCT related.productId
        """
        
        all_results = []
        individual_times = []
        
        for i, product_id in enumerate(product_ids):
            print(f"  Test {i+1}/{len(product_ids)}: ProductID = {product_id}")
            result = self.measure_query_time(query, {"productId": product_id})
            all_results.append(result)
            individual_times.append({
                "product_id": product_id,
                "avg_time_ms": result["avg_time_ms"],
                "min_time_ms": result["min_time_ms"],
                "max_time_ms": result["max_time_ms"],
                "record_count": result["record_count"],
                "iterations": result["iterations"]
            })
            print(f"    Thời gian trung bình: {result['avg_time_ms']:.2f} ms, Tìm thấy: {result['record_count']} sản phẩm")
        
        avg_results = {
            "avg_time_ms": statistics.mean([r["avg_time_ms"] for r in all_results]),
            "min_time_ms": min([r["min_time_ms"] for r in all_results]),
            "max_time_ms": max([r["max_time_ms"] for r in all_results]),
            "median_time_ms": statistics.median([r["avg_time_ms"] for r in all_results]),
            "avg_record_count": statistics.mean([r["record_count"] for r in all_results]),
            "total_tests": len(all_results),
            "individual_results": individual_times
        }
        
        return avg_results
    
    def benchmark_shortest_path(self, product_pairs: List[tuple]) -> Dict[str, Any]:
        """
        Query 4: Tìm đường đi ngắn nhất (Shortest Path)
        Tìm chuỗi "cùng mua" ngắn nhất giữa hai sản phẩm
        """
        print("Đang chạy benchmark: Shortest Path...")
        
        # Method 1: Sử dụng algo.all_simple_paths với đúng 4 tham số
        query_method1 = """
        MATCH (start:Product {productId: $startId}), (end:Product {productId: $endId})
        CALL algo.all_simple_paths(start, end, ["BOUGHT_TOGETHER"], 5) YIELD path
        RETURN path
        ORDER BY length(path)
        LIMIT 1
        """
        
        # Method 2: Sử dụng variable length path với BFS approach
        query_method2 = """
        MATCH (start:Product {productId: $startId}), (end:Product {productId: $endId})
        MATCH path = (start)-[:BOUGHT_TOGETHER*1..4]-(end)
        RETURN path
        ORDER BY length(path)
        LIMIT 1
        """
        
        all_results = []
        individual_times = []
        method_used = []
        
        for i, (start_id, end_id) in enumerate(product_pairs):
            print(f"  Test {i+1}/{len(product_pairs)}: {start_id} -> {end_id}")
            
            result = None
            used_method = "none"
            
            try:
                # Thử method 1 trước (algo.all_simple_paths)
                result = self.measure_query_time(query_method1, {"startId": start_id, "endId": end_id})
                used_method = "algo.all_simple_paths"
                print(f"    Sử dụng method 1 (algo.all_simple_paths)")
            except Exception as e:
                print(f"    Method 1 failed: {str(e)[:100]}...")
                try:
                    # Fallback to method 2 (variable length path)
                    result = self.measure_query_time(query_method2, {"startId": start_id, "endId": end_id})
                    used_method = "variable_length_path"
                    print(f"    Sử dụng method 2 (variable length path)")
                except Exception as e2:
                    print(f"    Method 2 failed: {str(e2)[:100]}...")
                    # Thử method đơn giản nhất
                    query_simple = """
                    MATCH (start:Product {productId: $startId})
                    MATCH (end:Product {productId: $endId})
                    MATCH path = (start)-[:BOUGHT_TOGETHER*1..3]-(end)
                    RETURN path, length(path) as pathLength
                    ORDER BY pathLength
                    LIMIT 1
                    """
                    try:
                        result = self.measure_query_time(query_simple, {"startId": start_id, "endId": end_id})
                        used_method = "simple_path"
                        print(f"    Sử dụng method 3 (simple path)")
                    except Exception as e3:
                        print(f"    All methods failed: {str(e3)[:100]}...")
                        continue
            
            if result:
                all_results.append(result)
                individual_times.append({
                    "start_id": start_id,
                    "end_id": end_id,
                    "avg_time_ms": result["avg_time_ms"],
                    "min_time_ms": result["min_time_ms"],
                    "max_time_ms": result["max_time_ms"],
                    "record_count": result["record_count"],
                    "method_used": used_method,
                    "iterations": result["iterations"]
                })
                method_used.append(used_method)
                print(f"    Thời gian trung bình: {result['avg_time_ms']:.2f} ms, Tìm thấy: {result['record_count']} đường đi")
        
        if not all_results:
            return {"error": "All shortest path methods failed"}
        
        avg_results = {
            "avg_time_ms": statistics.mean([r["avg_time_ms"] for r in all_results]),
            "min_time_ms": min([r["min_time_ms"] for r in all_results]),
            "max_time_ms": max([r["max_time_ms"] for r in all_results]),
            "median_time_ms": statistics.median([r["avg_time_ms"] for r in all_results]),
            "successful_tests": len(all_results),
            "total_attempted": len(product_pairs),
            "methods_used": list(set(method_used)),
            "individual_results": individual_times
        }
        
        return avg_results
    
    def benchmark_pagerank(self) -> Dict[str, Any]:
        """
        Query 5: Thuật toán PageRank
        Tìm sản phẩm "quan trọng" nhất
        """
        print("Đang chạy benchmark: PageRank Algorithm...")
        
        # Method 1: Thử sử dụng pagerank.get() đúng syntax
        query_method1 = """
        CALL pagerank.get() YIELD node, rank
        MATCH (p:Product)
        WHERE node = p
        RETURN p.productId, rank
        ORDER BY rank DESC
        LIMIT 10
        """
        
        # Method 2: Fallback - tính PageRank thủ công đơn giản
        query_method2 = """
        MATCH (p:Product)
        OPTIONAL MATCH (p)-[:BOUGHT_TOGETHER]-(related:Product)
        WITH p, count(related) as connections
        RETURN p.productId, connections
        ORDER BY connections DESC
        LIMIT 10
        """
        
        try:
            result = self.measure_query_time(query_method1, iterations=2)
            return result
        except Exception as e:
            print(f"PageRank method 1 failed: {e}")
            try:
                print("Fallback to connection counting method...")
                result = self.measure_query_time(query_method2, iterations=3)
                return result
            except Exception as e2:
                print(f"PageRank method 2 also failed: {e2}")
                # Method 3: Simplest approach - just count nodes
                query_simple = """
                MATCH (p:Product)
                RETURN count(p) as total_products
                """
                result = self.measure_query_time(query_simple, iterations=3)
                return result
    
    def run_all_benchmarks(self, sample_size: int = 10) -> Dict[str, Any]:
        """
        Chạy tất cả các benchmark
        """
        print("Bắt đầu chạy benchmark cho Memgraph...")
        print(f"Sample size: {sample_size} products")
        
        # Lấy sample data
        print("Đang lấy sample data...")
        product_ids = self.get_random_product_ids(sample_size)
        
        if len(product_ids) < 2:
            raise Exception("Cần ít nhất 2 sản phẩm để chạy benchmark")
        
        # Tạo các cặp sản phẩm cho shortest path test
        product_pairs = []
        for i in range(min(5, len(product_ids) // 2)):  # Tạo tối đa 5 cặp
            start_idx = i * 2
            end_idx = start_idx + 1
            if end_idx < len(product_ids):
                product_pairs.append((product_ids[start_idx], product_ids[end_idx]))
        
        # Chạy các benchmark
        benchmarks = {}
        
        # Query 1: Single Node Lookup
        benchmarks["single_node_lookup"] = self.benchmark_single_node_lookup(product_ids)
        
        # Query 2: 1-hop Neighbors
        benchmarks["1hop_neighbors"] = self.benchmark_1hop_neighbors(product_ids)
        
        # Query 3: 2-hop Neighbors  
        benchmarks["2hop_neighbors"] = self.benchmark_2hop_neighbors(product_ids)
        
        # Query 4: Shortest Path
        if product_pairs:
            benchmarks["shortest_path"] = self.benchmark_shortest_path(product_pairs)
        
        # Query 5: PageRank
        benchmarks["pagerank"] = self.benchmark_pagerank()
        
        return benchmarks
    
    def save_results(self, results: Dict[str, Any], filename: str = "benchmark_results.json"):
        """
        Lưu kết quả benchmark vào file JSON
        """
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(results, f, indent=2, ensure_ascii=False)
        print(f"Kết quả đã được lưu vào {filename}")
    
    def print_results(self, results: Dict[str, Any]):
        """
        In kết quả benchmark ra console với thông tin chi tiết cho từng query
        """
        print("\n" + "="*80)
        print("KẾT QUẢ BENCHMARK MEMGRAPH")
        print("="*80)
        
        for query_name, result in results.items():
            if isinstance(result, dict) and 'error' not in result:
                print(f"\n{query_name.upper().replace('_', ' ')}:")
                print(f"  Thời gian trung bình: {result['avg_time_ms']:.2f} ms")
                print(f"  Thời gian tối thiểu: {result['min_time_ms']:.2f} ms")
                print(f"  Thời gian tối đa: {result['max_time_ms']:.2f} ms")
                print(f"  Thời gian median: {result['median_time_ms']:.2f} ms")
                
                if 'avg_record_count' in result:
                    print(f"  Số bản ghi trung bình: {result['avg_record_count']:.1f}")
                elif 'record_count' in result:
                    print(f"  Số bản ghi: {result['record_count']}")
                
                if 'total_tests' in result:
                    print(f"  Tổng số test: {result['total_tests']}")
                
                if 'successful_tests' in result and 'total_attempted' in result:
                    success_rate = (result['successful_tests'] / result['total_attempted']) * 100
                    print(f"  Tỷ lệ thành công: {success_rate:.1f}% ({result['successful_tests']}/{result['total_attempted']})")
                
                if 'methods_used' in result:
                    print(f"  Methods sử dụng: {', '.join(result['methods_used'])}")
                
                # In chi tiết từng query riêng lẻ
                if 'individual_results' in result:
                    print(f"  Chi tiết từng test:")
                    for i, individual in enumerate(result['individual_results'][:5]):  # Chỉ hiển thị 5 đầu tiên
                        if 'product_id' in individual:
                            print(f"    Test {i+1}: {individual['product_id']} -> {individual['avg_time_ms']:.2f}ms", end="")
                            if 'record_count' in individual:
                                print(f" ({individual['record_count']} records)", end="")
                        elif 'start_id' in individual:
                            print(f"    Test {i+1}: {individual['start_id']} -> {individual['end_id']} -> {individual['avg_time_ms']:.2f}ms", end="")
                            if 'record_count' in individual:
                                print(f" ({individual['record_count']} paths)", end="")
                            if 'method_used' in individual:
                                print(f" [{individual['method_used']}]", end="")
                        print()
                    
                    if len(result['individual_results']) > 5:
                        print(f"    ... và {len(result['individual_results']) - 5} test khác")
            
            elif isinstance(result, dict) and 'error' in result:
                print(f"\n{query_name.upper().replace('_', ' ')}: LỖI")
                print(f"  {result['error']}")
        
        print("\n" + "="*80)

def main():
    # Cấu hình kết nối - điều chỉnh theo môi trường của bạn
    URI = "bolt://localhost:7687"
    USER = ""  # Memgraph thường không cần user/password
    PASSWORD = ""
    
    # Khởi tạo benchmark
    benchmark = MemgraphBenchmark(URI, USER, PASSWORD)
    
    try:
        # Chạy benchmark với 15 sản phẩm mẫu
        results = benchmark.run_all_benchmarks(sample_size=15)
        
        # In kết quả
        benchmark.print_results(results)
        
        # Lưu kết quả
        benchmark.save_results(results, "memgraph_benchmark_results.json")
        
    except Exception as e:
        print(f"Lỗi khi chạy benchmark: {e}")
    finally:
        benchmark.close()

if __name__ == "__main__":
    main()