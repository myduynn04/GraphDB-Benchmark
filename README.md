# 📊 Benchmark Hiệu năng Graph Database: Neo4j vs. Memgraph vs. TigerGraph

![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)
![Python](https://img.shields.io/badge/Python-3.9%2B-blue)
![Docker](https://img.shields.io/badge/Docker-Required-blue)

Dự án này thực hiện so sánh hiệu năng toàn diện giữa ba cơ sở dữ liệu đồ thị phổ biến: **Neo4j**, **Memgraph**, và **TigerGraph**. Mục tiêu là đánh giá khả năng của chúng trên các tác vụ thực tế, từ tốc độ nạp dữ liệu, mức tiêu thụ tài nguyên, cho đến hiệu năng thực thi các loại truy vấn khác nhau.

## 🚀 Cách chạy lại Benchmark

### Yêu cầu
- Python 3.9+
- Docker và Docker Compose
- Git

### Các bước thực hiện
1.  **Clone repository:**
    ```bash
    git clone <URL_CUA_REPOSITORY_NAY>
    cd BenchmarkGraphDB
    ```

2.  **Cài đặt thư viện Python:**
    ```bash
    pip install -r requirements.txt
    ```

3.  **Tải dữ liệu (nếu cần):**
    Script sẽ tự động tải bộ dữ liệu SNAP của Amazon. Đảm bảo bạn có kết nối internet.

4.  **Chạy các kịch bản benchmark:**
    Thực thi các script cho từng cơ sở dữ liệu. Mỗi script sẽ tự khởi tạo container Docker, nạp dữ liệu, đo lường và tự dọn dẹp.

    ```bash
    # Chạy benchmark cho Neo4j
    python neo4j/storage.py
    python neo4j/performance.py

    # Chạy benchmark cho Memgraph
    python memgraph/storage.py
    python memgraph/performance.py

    # Chạy benchmark cho TigerGraph
    python tigergraph/storage.py
    python tigergraph/performance.py
    ```

## 📈 Kết quả Benchmark

Dưới đây là kết quả tổng hợp được thực thi trên môi trường được mô tả ở phần sau.

### 1. Thời gian nạp dữ liệu
*Thời gian cần để nạp 262k đỉnh và 1.2M cạnh.*

| Database | Online | Offline |
| :--- | :--- | :--- |
| **Neo4j** | 26.62s | **8.14s** |
| **Memgraph** | 65.38s | N/A |
| **TigerGraph** | 30.18s | N/A |

### 2. Yêu cầu tài nguyên hệ thống (Sau khi nạp)
*Tài nguyên sử dụng ở trạng thái nghỉ (idle).*

| Database | Storage Footprint | CPU Usage (Idle) | RAM Usage (Idle) |
| :--- | :--- | :--- | :--- |
| **Neo4j** | **90.55 MB** | 0.94% | 2.31 GiB |
| **Memgraph** | 99.26 MB | **0.06%** | **723.4 MiB** |
| **TigerGraph** | 142 MB | 71.19% | 3.42 GiB |

### 3. Hiệu năng truy vấn (Thời gian thực thi trung bình - giây)
*Càng thấp càng tốt.*

| Query | Neo4j | Memgraph | TigerGraph |
| :--- | :--- | :--- | :--- |
| **Q1: Single Node Lookup** | 0.00797 | 0.0880 | **0.0071** |
| **Q2: 1-hop Neighbors** | 0.00993 | 0.0880 | **0.0077** |
| **Q3: 2-hop Neighbors** | **0.00971** | 0.0881 | 0.0898 |
| **Q4: Shortest Path** | 0.03146 | 7.6862 | **0.0175** |
| **Q5: PageRank** | **0.3352** | 0.5758 | 3.7620 |

## 💡 Phân tích và Kết luận

- **Neo4j**: Thể hiện sự **cân bằng** tốt nhất. Hiệu năng truy vấn ổn định trên diện rộng, thời gian nạp dữ liệu (đặc biệt là offline) rất nhanh, và yêu cầu tài nguyên ở mức vừa phải. Đây là lựa chọn vững chắc cho các ứng dụng đa dụng.

- **Memgraph**: **Tiết kiệm tài nguyên nhất** ở trạng thái nghỉ (CPU và RAM thấp nhất). Tuy nhiên, thời gian nạp dữ liệu online lâu hơn và hiệu năng thuật toán Shortest Path chưa được tối ưu bằng các đối thủ trong thử nghiệm này.

- **TigerGraph**: **Vượt trội trong các truy vấn duyệt đồ thị cơ bản** và thuật toán Shortest Path. Tuy nhiên, nó đòi hỏi tài nguyên hệ thống (CPU, RAM, Storage) cao nhất và hiệu năng thuật toán PageRank chậm hơn. Phù hợp cho các hệ thống lớn, ưu tiên tốc độ duyệt và phân tích đường đi.

---

## 🔬 Phương pháp luận Benchmark

### Các Cơ sở dữ liệu
- **Neo4j**: `neo4j:5.18.0`
- **Memgraph**: `memgraph/memgraph-mage:latest`
- **TigerGraph**: `tigergraph/community:4.2.0`

### Môi trường
- **CPU**: Intel Core i7-9750H (6 nhân, 12 luồng, 2.6 GHz)
- **RAM**: 16 GB DDR4
- **Ổ cứng**: SSD NVMe
- **Hệ điều hành**: Windows 11 Pro
- **Docker**: Cấp phát ~7.6 GB RAM và 12 luồng CPU.

### Bộ dữ liệu
- **Nguồn**: SNAP: Amazon co-purchasing network
- **Thông số**: 262,111 đỉnh, 1,234,877 cạnh.

### Các Truy vấn
- **Q1: Single Node Lookup**: Đánh giá hiệu quả của **indexing**.
- **Q2: 1-hop Neighbors**: Đánh giá hiệu quả **duyệt quan hệ cơ bản**.
- **Q3: 2-hop Neighbors**: Đánh giá khả năng **duyệt sâu hơn**.
- **Q4: Shortest Path**: Đánh giá hiệu năng **thuật toán tìm đường đi**.
- **Q5: PageRank**: Đánh giá hiệu năng **thuật toán phân tích