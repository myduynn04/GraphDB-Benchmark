import mgclient

conn = mgclient.connect(host="localhost", port=7687)
cur = conn.cursor()

# Lấy toàn bộ thủ tục MAGE có sẵn
cur.execute("CALL mg.procedures() YIELD name RETURN name;")
names = [row[0] for row in cur.fetchall()]

mage = [n for n in names if n.startswith("algo.") or n.startswith("pagerank.")]
print("MAGE procedures found:" if mage else "No MAGE procedures found.")
for n in mage:
    print(" -", n)

conn.close()
