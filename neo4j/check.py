import os
import time
import json
from neo4j import GraphDatabase

# --- PHẦN CẤU HÌNH ---
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "password"
CONTAINER_NAME = "neo4j-storage-check"

# --- CÁC HÀM HỖ TRỢ ---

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

# --- HÀM KIỂM TRA DATABASE ---

def check_neo4j_database():
    print("\n" + "="*50)
    print("  BẮT ĐẦU KIỂM TRA CƠ SỞ DỮ LIỆU NEO4J")
    print("="*50)

    results = {}
    try:
        print("[INFO] Chờ Neo4j sẵn sàng...")
        wait_for_neo4j(NEO4J_URI, NEO4J_USER, NEO4J_PASS)

        with GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS)) as driver:
            with driver.session(database="neo4j") as session:
                # Đếm số node
                node_count = session.run("MATCH (n) RETURN count(n) AS count").single()["count"]
                print(f"[KẾT QUẢ] Số node trong database: {node_count}")
                results["node_count"] = node_count

                # Đếm số relationship
                rel_count = session.run("MATCH ()-[r]->() RETURN count(r) AS count").single()["count"]
                print(f"[KẾT QUẢ] Số relationship trong database: {rel_count}")
                results["rel_count"] = rel_count

                # Liệt kê các nhãn (labels)
                labels = session.run("CALL db.labels() YIELD label RETURN label").values()
                labels = [label[0] for label in labels]
                print(f"[KẾT QUẢ] Các nhãn trong database: {labels}")
                results["labels"] = labels

                # Liệt kê các thuộc tính của node
                properties = {}
                for label in labels:
                    query = f"MATCH (n:{label}) RETURN keys(n) AS props LIMIT 1"
                    props = session.run(query).single()
                    properties[label] = props["props"] if props else []
                print(f"[KẾT QUẢ] Thuộc tính của các nhãn: {properties}")
                results["node_properties"] = properties

                # Liệt kê các loại relationship
                rel_types = session.run("CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType").values()
                rel_types = [rel[0] for rel in rel_types]
                print(f"[KẾT QUẢ] Các loại relationship: {rel_types}")
                results["relationship_types"] = rel_types

                # Lấy mẫu 5 node
                sample_nodes = session.run("MATCH (n) RETURN n.id AS id LIMIT 5").values()
                print(f"[KẾT QUẢ] Mẫu 5 node: {[row[0] for row in sample_nodes]}")
                results["sample_nodes"] = [row[0] for row in sample_nodes]

                # Lấy mẫu 5 relationship
                sample_rels = session.run("MATCH (p1)-[r]->(p2) RETURN p1.id, type(r), p2.id LIMIT 5").values()
                print(f"[KẾT QUẢ] Mẫu 5 relationship: {[(row[0], row[1], row[2]) for row in sample_rels]}")
                results["sample_relationships"] = [(row[0], row[1], row[2]) for row in sample_rels]

        # Lưu kết quả
        save_results(os.path.join(PROJECT_ROOT, f"neo4j_database_check_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

        print("\n--------------------------------------------------")
        print("[TỔNG KẾT] Kiểm tra cơ sở dữ liệu:")
        print(f"  Số node: {results['node_count']}")
        print(f"  Số relationship: {results['rel_count']}")
        print(f"  Nhãn: {results['labels']}")
        print(f"  Thuộc tính của node: {results['node_properties']}")
        print(f"  Loại relationship: {results['relationship_types']}")
        print("--------------------------------------------------")

    except Exception as e:
        print(f"[LỖI] Kiểm tra cơ sở dữ liệu thất bại: {e}")
        results["error"] = str(e)
        save_results(os.path.join(PROJECT_ROOT, f"neo4j_database_check_error_{time.strftime('%Y%m%d_%H%M%S')}.json"), results)

# --- HÀM CHÍNH ---

if __name__ == "__main__":
    print("Bắt đầu kiểm tra cơ sở dữ liệu Neo4j...")
    check_neo4j_database()