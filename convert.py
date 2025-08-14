import csv

nodes = set()
edges = []

# Đọc file và xử lý
with open("Amazon0302.txt", "r") as f:
    for line in f:
        if line.startswith("#"):
            continue  # bỏ comment
        src, dst = line.strip().split()
        nodes.add(src)
        nodes.add(dst)
        edges.append((src, dst, "BOUGHT_TOGETHER"))

# Ghi nodes.csv
with open("nodes.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["id:ID"])
    for n in sorted(nodes, key=int):
        writer.writerow([n])

# Ghi edges.csv
with open("edges.csv", "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([":START_ID", ":END_ID", ":TYPE"])
    writer.writerows(edges)

print("✅ Đã tạo nodes.csv và edges.csv")
