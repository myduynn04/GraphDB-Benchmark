from neo4j import GraphDatabase

MEMGRAPH_URI = "bolt://localhost:7687"  # sửa port nếu khác
driver = GraphDatabase.driver(MEMGRAPH_URI)

with driver.session() as session:
    # Đếm số node theo label
    result = session.run("MATCH (n) RETURN labels(n) AS label, count(*) AS cnt")
    print("Nodes:")
    for rec in result:
        print(f"{rec['label']}: {rec['cnt']}")

    # Đếm số relationship theo type
    result = session.run("MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS cnt")
    print("\nRelationships:")
    for rec in result:
        print(f"{rec['type']}: {rec['cnt']}")

driver.close()
