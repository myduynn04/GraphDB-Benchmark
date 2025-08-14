
import time
import subprocess
import sys
import json
from gqlalchemy import Memgraph
import pandas as pd
import logging
from statistics import mean

# Thiết lập logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Đường dẫn tới file CSV
NODES_FILE = r"D:\Dowload\Paper\BenchmarkGraphDB\data_processed\nodes_clean.csv"
EDGES_FILE = r"D:\Dowload\Paper\BenchmarkGraphDB\data_processed\edges_clean.csv"

# Số lần chạy benchmark
NUM_RUNS = 1

def start_docker():
    """Khởi động container Memgraph và đo thời gian khởi động + sẵn sàng."""
    logger.info("Starting Memgraph Docker container...")
    t0 = time.perf_counter()
    try:
        # Xóa container cũ nếu tồn tại
        subprocess.run(["docker", "rm", "-f", "memgraph"], check=False)
        subprocess.run(
            ["docker", "run", "-d", "-p", "7687:7687", "--name", "memgraph", "memgraph/memgraph-mage:latest"],
            check=True
        )
        # Đợi Memgraph sẵn sàng
        for _ in range(120):
            try:
                Memgraph(host="localhost", port=7687).execute("RETURN 1")
                break
            except:
                time.sleep(0.5)
        docker_init_time = time.perf_counter() - t0
        logger.info(f"Docker init (container + ready): {docker_init_time:.4f} seconds")
        return docker_init_time
    except subprocess.CalledProcessError as e:
        logger.error(f"Failed to start Docker container: {e}")
        sys.exit(1)

def connect_memgraph():
    """Kết nối tới Memgraph."""
    try:
        memgraph = Memgraph(host="localhost", port=7687)
        memgraph.execute("MATCH (n) RETURN n LIMIT 1")
        logger.info("Successfully connected to Memgraph")
        return memgraph
    except Exception as e:
        logger.error(f"Failed to connect to Memgraph: {e}")
        sys.exit(1)

def create_constraints(memgraph):
    logger.info("Creating constraints...")
    start_time = time.perf_counter()
    try:
        # Existence constraint (thuộc tính phải tồn tại)
        memgraph.execute("CREATE CONSTRAINT ON (n:Product) ASSERT EXISTS (n.productId)")
        # Uniqueness constraint (tùy nhu cầu benchmark)
        # memgraph.execute("CREATE CONSTRAINT ON (n:Product) ASSERT n.productId IS UNIQUE")

        # (khuyến nghị) tạo index để MATCH theo productId nhanh hơn
        memgraph.execute("CREATE INDEX ON :Product(productId)")

        end_time = time.perf_counter()
        logger.info(f"Constraint/index creation time: {end_time - start_time:.4f} seconds")
        return end_time - start_time
    except Exception as e:
        logger.error(f"Failed to create constraints: {e}")
        sys.exit(1)


def load_nodes(memgraph, batch_size=1000000):
    """Nạp dữ liệu nodes từ CSV theo batch và đo thời gian."""
    logger.info("Loading nodes from CSV...")
    start_time = time.perf_counter()
    try:
        df = pd.read_csv(NODES_FILE, usecols=["productId"])
        rows = df["productId"].tolist()
        for i in range(0, len(rows), batch_size):
            chunk = rows[i:i + batch_size]
            memgraph.execute(
                "UNWIND $rows AS pid CREATE (:Product {productId: pid})",
                {"rows": chunk}
            )
        end_time = time.perf_counter()
        logger.info(f"Node loading time: {end_time - start_time:.4f} seconds")
        return end_time - start_time
    except Exception as e:
        logger.error(f"Failed to load nodes: {e}")
        sys.exit(1)

'''
def load_edges(memgraph, batch_size=100000):
    """Nạp dữ liệu edges từ CSV theo batch và đo thời gian."""
    logger.info("Loading edges from CSV...")
    start_time = time.perf_counter()
    try:
        df = pd.read_csv(EDGES_FILE, usecols=["startNodeId", "endNodeId", "relationshipType"])
        edges = [
            {"start": row["startNodeId"], "end": row["endNodeId"], "type": row["relationshipType"]}
            for _, row in df.iterrows()
        ]
        for i in range(0, len(edges), batch_size):
            chunk = edges[i:i + batch_size]
            memgraph.execute(
                "UNWIND $edges AS e "
                "MATCH (a:Product {productId: e.start}), (b:Product {productId: e.end}) "
                "CREATE (a)-[:BOUGHT_TOGETHER]->(b)",
                {"edges": chunk}
            )
        end_time = time.perf_counter()
        logger.info(f"Edge loading time: {end_time - start_time:.4f} seconds")
        return end_time - start_time
    except Exception as e:
        logger.error(f"Failed to load edges: {e}")
        sys.exit(1)
'''
def load_edges(memgraph, batch_size=1000000):
    """Nạp dữ liệu edges từ CSV theo batch và đo thời gian."""
    logger.info("Loading edges from CSV...")
    start_time = time.perf_counter()
    try:
        for chunk_df in pd.read_csv(EDGES_FILE, usecols=["startNodeId", "endNodeId", "relationshipType"], chunksize=batch_size):
            # Validate relationshipType trong chunk
            if not (chunk_df["relationshipType"] == "BOUGHT_TOGETHER").all():
                unique_types = chunk_df["relationshipType"].unique()
                logger.error(f"Unexpected relationship types in chunk: {unique_types}")
                sys.exit(1)
            
            # Build list edges (chỉ start và end, vì type hardcode)
            edges = [
                {"start": row["startNodeId"], "end": row["endNodeId"]}
                for _, row in chunk_df.iterrows()
            ]
            
            # Execute query Cypher
            memgraph.execute(
                "UNWIND $edges AS e "
                "MATCH (a:Product {productId: e.start}), (b:Product {productId: e.end}) "
                "CREATE (a)-[:BOUGHT_TOGETHER]->(b)",
                {"edges": edges}
            )
        
        end_time = time.perf_counter()
        logger.info(f"Edge loading time: {end_time - start_time:.4f} seconds")
        return end_time - start_time
    except Exception as e:
        logger.error(f"Failed to load edges: {e}")
        sys.exit(1)
def count_nodes_edges(memgraph):
    """Đếm số node và relationship."""
    try:
        node_count = memgraph.execute_and_fetch("MATCH (n) RETURN count(n) AS count").__next__()["count"]
        edge_count = memgraph.execute_and_fetch("MATCH ()-[r]->() RETURN count(r) AS count").__next__()["count"]
        return node_count, edge_count
    except Exception as e:
        logger.error(f"Failed to count nodes/edges: {e}")
        return 0, 0

def run_benchmark():
    """Chạy một lần benchmark và trả về kết quả."""
    # Khởi động Docker
    docker_init_time = start_docker()

    # Kết nối Memgraph
    memgraph = connect_memgraph()

    # Đo tổng thời gian online
    total_start = time.perf_counter()

    # Tạo constraint
    constraint_time = create_constraints(memgraph)

    # Nạp nodes
    nodes_time = load_nodes(memgraph, batch_size=1000000)

    # Nạp edges
    edges_time = load_edges(memgraph, batch_size=1000000)

    # Tổng thời gian online
    total_online_time = time.perf_counter() - total_start

    # Đếm node và edge
    node_count, edge_count = count_nodes_edges(memgraph)

    # Xóa dữ liệu để chuẩn bị cho lần chạy tiếp theo
    #TODO
    #memgraph.execute("MATCH (n) DETACH DELETE n")

    return {
        "docker_init_time": docker_init_time,
        "constraint_time": constraint_time,
        "nodes_time": nodes_time,
        "edges_time": edges_time,
        "total_online_time": total_online_time,
        "node_count": node_count,
        "edge_count": edge_count
    }

def main():
    """Hàm chính để chạy benchmark nhiều lần và lưu kết quả."""
    logger.info("Starting Memgraph benchmark...")
    results = []

    for i in range(NUM_RUNS):
        logger.info(f"\n=== Run {i + 1}/{NUM_RUNS} ===")
        result = run_benchmark()
        results.append(result)

    # Tính trung bình
    avg_results = {
        "docker_init_time": mean(r["docker_init_time"] for r in results),
        "constraint_time": mean(r["constraint_time"] for r in results),
        "nodes_time": mean(r["nodes_time"] for r in results),
        "edges_time": mean(r["edges_time"] for r in results),
        "total_online_time": mean(r["total_online_time"] for r in results),
        "node_count": results[-1]["node_count"],  # Lấy của lần cuối
        "edge_count": results[-1]["edge_count"]   # Lấy của lần cuối
    }

    # Ghi kết quả ra console
    logger.info("\n=== Average Benchmark Results ===")
    logger.info(f"Docker init time: {avg_results['docker_init_time']:.4f} seconds")
    logger.info(f"Constraint creation time: {avg_results['constraint_time']:.4f} seconds")
    logger.info(f"Node loading time: {avg_results['nodes_time']:.4f} seconds")
    logger.info(f"Edge loading time: {avg_results['edges_time']:.4f} seconds")
    logger.info(f"Total online time: {avg_results['total_online_time']:.4f} seconds")
    logger.info(f"Node count: {avg_results['node_count']}")
    logger.info(f"Edge count: {avg_results['edge_count']}")

    # Lưu kết quả vào JSON
    with open("memgraph_benchmark_results.json", "w") as f:
        json.dump({"runs": results, "average": avg_results}, f, indent=4)
    logger.info("Results saved to memgraph_benchmark_results.json")

    # Dừng container
    #subprocess.run(["docker", "stop", "memgraph"], check=False)
    #subprocess.run(["docker", "rm", "memgraph"], check=False)

if __name__ == "__main__":
    main()
