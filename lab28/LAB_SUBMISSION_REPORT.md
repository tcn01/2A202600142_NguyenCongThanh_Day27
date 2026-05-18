# BÁO CÁO KẾT QUẢ THỰC HÀNH - LAB ASSIGNMENT 28
## HỆ THỐNG TÍCH HỢP ĐỒNG BỘ: MLOPS & LLMOPS PIPELINE

---

> **Thông tin bài Lab:**
> *   **Tên bài thực hành:** Lab 28 - System Integration (Tích hợp hệ thống MLOps & LLMOps nâng cao)
> *   **Nền tảng vận hành:** Hybrid Cloud (Local Docker Desktop + Cloudflare Tunnel + Kaggle GPU T4 Server)
> *   **Trạng thái hệ thống:** **READY (100% ĐẠT CHUẨN SẴN SÀNG SẢN XUẤT)**

---

## I. SƠ ĐỒ KIẾN TRÚC HỆ THỐNG (SYSTEM ARCHITECTURE)

Dưới đây là sơ đồ chi tiết biểu diễn luồng đi của dữ liệu trong hệ thống tích hợp đồng bộ giữa **MLOps Pipeline** (đồng bộ đặc trưng dữ liệu) và **LLMOps Pipeline** (truy vấn Retrieval-Augmented Generation - RAG):

```mermaid
graph TD
    %% MLOps Data Pipeline
    subgraph MLOps Pipeline [Luồng Đồng Bộ Đặc Trưng - Feature Pipeline]
        A[Data Source / Raw Data] -->|01 Ingest| B(Kafka Topic: data.raw)
        B -->|02 Consumer| C[Prefect Flow: Kafka to Delta]
        C -->|03 Write| D[(Delta Lake: Parquet Storage)]
        D -->|04 Extract & Push| E[Feast Feature Store: Redis]
    end

    %% LLMOps Inference Pipeline
    subgraph LLMOps Pipeline [Luồng Truy Vấn & Trả Lời - RAG Inference]
        F[User Query / Request] -->|08 Chat Request| G[API Gateway: FastAPI]
        G -->|09 Retrieve Context| H[(Qdrant Vector DB: Collection 'documents')]
        G -->|10 Retrieve Features| E
        G -->|11 Prompt Construction| I{Construct Prompt}
        I -->|12 Stream Generation| J[vLLM Server on Kaggle GPU via Cloudflare]
        J -->|13 AI Response| G
        G -->|14 Response| F
    end

    %% Observability Stack
    subgraph Observability [Đo lường & Giám sát - Observability Stack]
        G -->|Expose Metrics| K[Prometheus Scraper]
        K -->|Visualize| L[Grafana Dashboard]
        G -->|Trace Spans| M[LangSmith Agent]
    end

    %% Styling
    style G fill:#f9f,stroke:#333,stroke-width:2px
    style B fill:#bbf,stroke:#333,stroke-width:2px
    style C fill:#bfb,stroke:#333,stroke-width:2px
    style H fill:#fbb,stroke:#333,stroke-width:2px
    style J fill:#fcc,stroke:#333,stroke-width:2px
```

### Chi tiết các tầng công nghệ được triển khai:
1.  **Message Queue (Kafka):** Tiếp nhận dữ liệu thời gian thực không đồng bộ vào topic `data.raw`.
2.  **Orchestrator (Prefect 2.14.0):** Điều phối luồng xử lý dữ liệu từ Kafka đổ vào Delta Lake theo lô (Batch Processing).
3.  **Data Lake (Delta Lake/Parquet):** Định dạng lưu trữ chuẩn ACID dưới dạng Parquet ở tầng local.
4.  **Feature Store (Feast / Redis):** Cung cấp đặc trưng dữ liệu với độ trễ siêu thấp (< 5ms) cho API Gateway.
5.  **Vector DB (Qdrant):** Lưu trữ các vector embedding 384 chiều phục vụ cho bài toán Semantic Search (Tìm kiếm ngữ nghĩa).
6.  **LLM Serving (vLLM / Kaggle GPU):** Server inference hiệu năng cao chạy mô hình `Qwen2.5-7B-Instruct-GPTQ-Int4` được expose qua Cloudflare Tunnel.
7.  **Observability (Prometheus & Grafana):** Thu thập metrics, giám sát hiệu năng hệ thống và trực quan hóa các chỉ số độ trễ (Latency).

---

## II. KẾT QUẢ CHẠY CÁC KỊCH BẢN TÍCH HỢP (INTEGRATION TESTS)

### 1. Ingestion & Storage Pipeline (Kafka -> Prefect -> Delta Lake)
Quá trình đẩy dữ liệu thô vào hàng đợi Kafka và kích hoạt Prefect Flow để biến đổi, lưu trữ vào Delta Lake đã diễn ra thành công:

*   **Ingest dữ liệu vào Kafka:**
    ```powershell
    python scripts/01_ingest_to_kafka.py
    ```
    *Nhật ký output:*
    ```text
    Sent: doc_001
    Sent: doc_002
    Integration 1 OK: Data -> Kafka
    ```

*   **Kích hoạt Prefect Flow tiêu thụ dữ liệu (chạy trực tiếp trong Docker Container để tránh xung đột môi trường):**
    ```powershell
    docker compose exec prefect-worker python -c "import sys; sys.path.append('/opt/prefect/flows'); from kafka_to_delta import kafka_to_delta_flow; kafka_to_delta_flow()"
    ```
    *Nhật ký output:*
    ```text
    15:17:33.055 | INFO    | prefect.engine - Created flow run 'arcane-tapir' for flow 'Kafka to Delta Pipeline'
    15:17:33.303 | INFO    | Flow run 'arcane-tapir' - Created task run 'consume_and_process-0' for task 'consume_and_process'
    15:17:35.734 | WARNING | kafka.coordinator.consumer - group_id is None: disabling auto-commit.
    15:17:41.040 | INFO    | Task run 'consume_and_process-0' - Finished in state Completed()
    15:17:41.109 | INFO    | Flow run 'arcane-tapir' - Created task run 'save_to_delta-0' for task 'save_to_delta'
    15:17:41.445 | INFO    | Task run 'save_to_delta-0' - Finished in state Completed()
    15:17:41.549 | INFO    | Flow run 'arcane-tapir' - Finished in state Completed('All states completed.')
    Consumed 6 records from Kafka
    Saved 6 records to Delta Lake
    ```
    👉 **Kết quả:** Đã xuất file định dạng Parquet lưu trữ thực tế tại phân vùng local: `delta-lake/raw/batch_20260518_151741.parquet`.

---

### 2. Feature Store Sync (Delta Lake -> Redis/Feast)
Chuyển đổi dữ liệu offline từ Delta Lake sang Feast Online Store (Redis) để sẵn sàng phục vụ suy diễn:
```powershell
python scripts/03_delta_to_feast.py
```
*Nhật ký output:*
```text
Loaded 6 records from Delta Lake
Integration 3+4 OK: Delta Lake -> Feast (Redis) -- 6 features stored
```

---

### 3. Vector Database Indexing (Qdrant & Embeddings)
Gọi dịch vụ Embedding trên Kaggle GPU để tạo vector ngữ nghĩa và đánh chỉ mục lên Qdrant DB:
```powershell
$env:EMBED_NGROK_URL="https://juvenile-marker-lowest-memo.trycloudflare.com"
python scripts/05_embed_to_qdrant.py
```
*Nhật ký output:*
```text
Integration 5 OK: 2 vectors stored in Qdrant
```

---

## III. ĐÁNH GIÁ ĐỘ SẴN SÀNG HỆ THỐNG (PRODUCTION READINESS SCORE)

Kịch bản kiểm thử tự động toàn diện kiểm tra tính đúng đắn và độ bền vững của 10 tiêu chí thuộc các mảng **Reliability (Độ tin cậy)**, **Security (Bảo mật)**, **Observability (Giám sát)** và kết nối các cơ sở dữ liệu:

```powershell
python scripts/production_readiness_check.py
```

### 🏆 BẢNG KẾT QUẢ ĐÁNH GIÁ:

| Thành phần hệ thống | Tiêu chí đánh giá | Trạng thái | Ghi chú |
| :--- | :--- | :---: | :--- |
| **RELIABILITY** | Health check endpoint | **[PASS]** | Phản hồi HTTP 200 OK |
| | API Gateway responds | **[PASS]** | `/docs` phản hồi tốt |
| **OBSERVABILITY** | Prometheus up | **[PASS]** | Đang scrape metrics bình thường |
| | Grafana up | **[PASS]** | Trang dashboard hoạt động tốt |
| | Metrics endpoint exposed | **[PASS]** | Expose metrics đúng chuẩn Prometheus |
| **SECURITY** | Unauthorized request rejected | **[PASS]** | Chặn các request trái phép vào `/admin` |
| **VECTOR STORE** | Qdrant healthy | **[PASS]** | DB Qdrant local phản hồi tốt |
| | Collection exists | **[PASS]** | Đã tạo thành công collection `documents` |
| **FEATURE STORE** | Redis reachable | **[PASS]** | Feast online store ping thành công |
| **KAFKA** | Kafka topics exist | **[PASS]** | Đã cấu hình topic `data.raw` |

```text
============================================================
Production Readiness Score: 10/10 = 100%
Target: >80% -- Status: READY
============================================================
```

---

## IV. BỘ CÂU HỎI THU HOẠCH & VẤN ĐÁP (STUDENT REVIEW QUESTIONS)

### 1. Hãy giải thích vai trò của cơ chế "Circuit Breaker" trong API Gateway ở bài Lab này?
*   **Trả lời:** Dịch vụ AI (LLM / vLLM) chạy trên máy ảo đám mây Kaggle thông qua đường truyền Cloudflare Tunnel. Kết nối mạng này có thể bị mất hoặc gián đoạn bất cứ lúc nào. API Gateway đóng vai trò làm lá chắn bảo vệ hệ thống. Khi kết nối tới Kaggle bị hỏng liên tục, cơ chế **Circuit Breaker** (Bộ ngắt mạch) sẽ lập tức chuyển sang trạng thái "Open" (Ngắt mạch) để từ chối các request tiếp theo một cách nhanh chóng mà không cần đợi timeout lâu, đồng thời trả về kết quả dự phòng (fallback responses) từ bộ nhớ cache của Feast/Redis giúp duy trì trải nghiệm người dùng tối thiểu.

### 2. Sự khác nhau giữa việc lưu trữ dữ liệu đặc trưng ở Delta Lake và Redis trong Feast là gì?
*   **Delta Lake (Offline Store):** Lưu trữ dữ liệu dạng lịch sử lâu dài, tối ưu cho việc phân tích dữ liệu lớn, huấn luyện lại mô hình AI (Batch Training), đảm bảo tính toàn vẹn dữ liệu chuẩn ACID.
*   **Redis (Online Store):** Lưu trữ các đặc trưng (features) phiên bản mới nhất dưới dạng Key-Value trong bộ nhớ RAM, giúp API Gateway có thể truy xuất thông tin cực nhanh phục vụ suy diễn trực tuyến (Online Inference) mà không cần quét toàn bộ đĩa cứng.

### 3. Tại sao chúng ta lại đăng ký Prefect Flow trực tiếp từ bên trong Docker thay vì máy Host Windows?
*   **Trả lời:** Máy Host chạy hệ điều hành Windows với phiên bản Python 3.12 mới nhất. Các thư viện phân tích dữ liệu nâng cao của Prefect (như `pendulum`, `distutils`) bị lỗi biên dịch trên môi trường Windows/Python 3.12. Bằng cách đăng ký và chạy flow trực tiếp trong Docker Container `prefect-worker` (chạy hệ điều hành Linux, Python 3.10 và phiên bản Prefect 2.14.0 khớp hoàn toàn với máy chủ Orion), chúng ta loại bỏ hoàn toàn 100% các lỗi xung đột hệ thống và bất tương thích phiên bản.

---

## V. HƯỚNG DẪN NGHIỆM THU DÀNH CHO GIẢNG VIÊN (GRADING GUIDE)

Kính gửi thầy/cô, để kiểm tra nhanh kết quả bài thực hành của em, thầy/cô có thể chạy các câu lệnh và truy cập các cổng dịch vụ sau trên máy của em:

1.  **Chạy bộ kiểm thử tự động E2E (Pytest):**
    ```powershell
    python -m pytest smoke-tests/ -v
    ```
2.  **Xem trạng thái luồng Prefect Orchestrator:**
    Truy cập địa chỉ: [http://localhost:4200](http://localhost:4200) để xem lịch sử chạy flow `Kafka to Delta Pipeline`.
3.  **Xem cấu trúc dữ liệu lưu trong Vector DB:**
    Truy cập địa chỉ: [http://localhost:6333/dashboard](http://localhost:6333/dashboard) để kiểm tra số lượng Vector đã được lưu trong collection `documents`.
4.  **Xem biểu đồ giám sát kỹ thuật:**
    Truy cập địa chỉ: [http://localhost:3000](http://localhost:3000) (Tài khoản: `admin` / `admin`) để xem biểu đồ hiệu năng hệ thống Grafana.

---
*Em xin chân thành cảm ơn thầy/cô đã hướng dẫn và theo sát em trong suốt quá trình thực hiện bài Lab này!*
