# Định Hướng Kỹ Thuật — Môn Hệ Thống Dữ Liệu (`DAE1411`)

> **Tên đề tài dự kiến:** *"Một PostgreSQL cho tất cả hay Polyglot Persistence? Xây dựng và đánh giá nền tảng dữ liệu cập nhật tự động cho hệ thống tra cứu – hỏi đáp pháp luật chuyên ngành tại Việt Nam"*
> **Quy mô môn học:** 2 tín chỉ (Bắt buộc chuyên ngành) — thiết kế phạm vi **sâu về kiến trúc hệ thống dữ liệu**, gọn về miền dữ liệu (chỉ đi sâu vào **1 nhánh luật**).

---

## 1. Chiến lược thu hẹp miền dữ liệu: Chỉ chọn 1 nhánh luật

Pháp luật Việt Nam có hàng trăm nghìn văn bản từ Trung ương đến địa phương. Nếu thu thập dàn trải, công sức sẽ bị đốt vào làm sạch rác dữ liệu thay vì giải quyết bài toán **Hệ thống dữ liệu (Data Platforms)**. Đi sâu vào **1 nhánh luật duy nhất** (quy mô khoảng **150 – 400 văn bản Trung ương**: Luật, Nghị định, Thông tư, Văn bản hợp nhất) là lựa chọn tối ưu cho học phần 2 tín chỉ.

### 3 lựa chọn nhánh luật phù hợp nhất (chọn 1 trong 3)

| Lựa chọn | Đặc điểm dữ liệu & vì sao hợp kỹ thuật | Ví dụ truy vấn thực tế làm nổi bật hệ thống |
|:---|:---|:---|
| ⭐ **1. Pháp luật Thuế & Hóa đơn điện tử** *(Khuyên chọn nhất)* | Thay đổi liên tục hàng năm (giảm thuế GTGT 10% → 8% theo từng giai đoạn 6 tháng, biểu thuế TNCN/TNDN, hóa đơn điện tử). Nhiều Thông tư sửa đổi của Bộ Tài chính và có sẵn nhiều **Văn bản hợp nhất (VBHN)** trên Công báo. Cấu trúc Điều/Khoản rất rõ. | *"Mặt hàng X chịu thuế suất GTGT bao nhiêu vào ngày 15/05/2023 so với ngày 15/08/2024?"* (RAG thông thường trả lời lẫn lộn; hệ thống có lọc hiệu lực trả lời chính xác). |
| **2. Pháp luật Lao động – Tiền lương – BHXH** | Rất gần gũi người dùng cuối (hợp đồng, nghỉ việc, thai sản, BHXH 1 lần, lương tối thiểu vùng đổi theo Nghị định từng năm, chuyển tiếp Luật BHXH 2014 → 2024). Dễ tự tạo bộ 50–100 câu hỏi kiểm thử. | *"Mức lương tối thiểu vùng I và điều kiện hưởng BHXH một lần áp dụng tại thời điểm tháng 10/2025 là gì?"* |
| **3. Pháp luật Ngân hàng – Thanh toán – Phòng chống rửa tiền** | Ngân hàng Nhà nước ban hành rất nhiều Thông tư sửa đổi và VBHN trên Công báo (ví dụ VBHN về Phòng, chống rửa tiền và Thanh toán không dùng tiền mặt). **Đồng điệu kiến thức nền với Môn 2 (AML)**. | *"Ngưỡng giao dịch giá trị lớn phải báo cáo theo quy định đang còn hiệu lực hôm nay là bao nhiêu và nằm ở văn bản nào?"* |

### Kỹ thuật khoanh vùng tự động để pipeline chỉ lấy đúng 1 nhánh luật
Để Orchestrator (Dagster) chạy tự động định kỳ mà không lấy lan man sang ngành khác, áp dụng bộ lọc 2 tầng:
1. **Tập hạt giống (Seed Documents):** Khởi tạo danh sách 3–5 bộ Luật gốc của nhánh đã chọn (ví dụ nhánh Thuế: *Luật Quản lý thuế, Luật Thuế GTGT, Luật Thuế TNDN, Luật Thuế TNCN*).
2. **Lọc Metadata + Mở rộng theo đồ thị dẫn chiếu 1–2 bước (Bounded Citation Crawl):**
   - Trên luồng RSS Công báo mới hàng ngày, chỉ nhận văn bản thỏa mãn: *(Cơ quan ban hành thuộc bộ chuyên ngành như Bộ Tài chính / Chính phủ / Quốc hội)* **VÀ** *(Tiêu đề/trích yếu khớp bộ từ khóa chuyên ngành **HOẶC** phần căn cứ/nội dung có dẫn chiếu sửa đổi, bổ sung, hướng dẫn các văn bản trong tập hạt giống)*.

---

## 2. Bài toán cốt lõi & Câu hỏi nghiên cứu

Một nền tảng dữ liệu phục vụ tra cứu và hỏi đáp pháp luật thực chất là bài toán **đa mô hình dữ liệu (Multi-model Data Platform)**:
1. **Dữ liệu có cấu trúc & thời gian (Relational + Temporal):** Số hiệu, ngày ban hành, cơ quan, khoảng thời gian hiệu lực `[valid_from, valid_to)` của từng Điều/Khoản.
2. **Dữ liệu văn bản phân cấp (Document/Tree):** Văn bản → Chương → Mục → Điều → Khoản → Điểm.
3. **Tìm kiếm từ khóa chính xác (Full-text / Lexical):** Thuật ngữ pháp lý, số hiệu văn bản (`Nghị định 123/2020/NĐ-CP`), mức phạt, tỷ lệ %.
4. **Tìm kiếm ngữ nghĩa (Vector):** Câu hỏi đời thường của người dân (*"công ty nợ lương 2 tháng nghỉ ngang có mất trợ cấp không"*).
5. **Đồ thị dẫn chiếu (Graph):** Văn bản B *sửa đổi khoản 2 Điều 5* của Văn bản A; Văn bản C *hướng dẫn* Văn bản A; Văn bản D *bãi bỏ* Văn bản B.

### Câu hỏi nghiên cứu trung tâm
> Trong quy mô thực tế của một hệ thống dữ liệu chuyên ngành (hàng chục nghìn đến hàng trăm nghìn đơn vị Điều/Khoản cập nhật liên tục), kiến trúc **PostgreSQL hợp nhất ("Just Use Postgres")** và kiến trúc **Đa hệ lưu trữ chuyên dụng (Polyglot Persistence)** đánh đổi như thế nào về:
> 1. **Hiệu năng truy vấn** (Latency p50/p95, QPS trên từng kiểu workload và Hybrid Search)?
> 2. **Chất lượng & tính đúng đắn của dữ liệu phục vụ** (Recall@K, MRR, và tỷ lệ loại bỏ điều khoản hết hiệu lực)?
> 3. **Tính nhất quán & độ tươi dữ liệu** (khoảng trễ bất nhất *inconsistency window* khi có văn bản sửa đổi mới từ pipeline)?
> 4. **Chi phí tài nguyên & độ phức tạp vận hành** (RAM, Disk, số tiến trình, khối lượng mã đồng bộ)?

---

## 3. Kiến trúc hệ thống đối chứng

```mermaid
flowchart LR
    subgraph Source["Nguồn chính thống"]
        CB["Công báo điện tử (RSS + DOCX)"]
        SM["Sitemap vbpl.vn (lastmod)"]
    end

    subgraph Orchestration["Data Pipeline (Dagster)"]
        ING["Sensor & Ingestion (Lọc đúng 1 nhánh luật)"]
        PAR["Parser: Tách Điều/Khoản + Bóc ngày hiệu lực & dẫn chiếu"]
        DQ["Data Quality Checks + Embedding"]
        ING --> PAR --> DQ
    end

    Source --> ING
    ING --> MINIO["MinIO (Raw Bronze DOCX/HTML)"]

    subgraph ArchA["Kiến trúc A: PostgreSQL All-in-one"]
        PGA["PostgreSQL 16: Relational + Range Temporal + JSONB + Full-text/BM25 + pgvector (HNSW) + Recursive CTE/AGE"]
    end

    subgraph ArchB["Kiến trúc B: Polyglot Persistence"]
        PGB["PostgreSQL (Source of Truth + Outbox)"]
        OS["OpenSearch (BM25 Vietnamese)"]
        QD["Qdrant (HNSW Vector)"]
        NEO["Neo4j (Đồ thị dẫn chiếu)"]
        PGB -. "Outbox / Sync Worker" .-> OS
        PGB -. "Outbox / Sync Worker" .-> QD
        PGB -. "Outbox / Sync Worker" .-> NEO
    end

    DQ --> PGA
    DQ --> PGB

    PGA --> API["Serving API (FastAPI): Hybrid RRF + Temporal Filter"]
    OS --> API
    QD --> API
    NEO --> API
```

### Đối chiếu thành phần kỹ thuật giữa 2 kiến trúc

| Thành phần | Kiến trúc A — PostgreSQL All-in-one | Kiến trúc B — Polyglot Persistence |
|:---|:---|:---|
| **Metadata & Phiên bản hiệu lực** | Bảng quan hệ + kiểu `daterange` + ràng buộc `EXCLUDE USING gist` | PostgreSQL (giữ vai trò hệ gốc - System of Record) |
| **Cấu trúc cây văn bản** | Bảng phân cấp `legal_units` + cột `JSONB` lưu ngữ cảnh | PostgreSQL / Document JSON |
| **Tìm kiếm từ khóa (BM25)** | `tsvector` + GIN index (kết hợp tách từ tiếng Việt `pyvi`) hoặc extension `pg_search` (ParadeDB BM25) | **OpenSearch** (custom analyzer tiếng Việt, BM25 chuẩn) |
| **Tìm kiếm ngữ nghĩa (Vector)** | Extension **`pgvector`** (chỉ mục HNSW, khoảng cách Cosine) | **Qdrant** (HNSW + Payload filtering theo `valid_from`/`valid_to`) |
| **Đồ thị sửa đổi / dẫn chiếu** | Bảng cạnh `citations` + **Recursive CTE** (hoặc extension **Apache AGE**) | **Neo4j** (Cypher traversal nhiều bước) |
| **Đảm bảo nhất quán khi cập nhật** | **1 ACID Transaction duy nhất** cho cả text, vector và cạnh đồ thị | **Transactional Outbox Pattern** đẩy từ PostgreSQL sang OpenSearch, Qdrant, Neo4j (nhất quán cuối cùng - Eventual Consistency) |

> [!TIP]
> **Giữ quy mô vừa vặn cho 2 tín chỉ:** Ở Kiến trúc B, bộ 3 **PostgreSQL + OpenSearch + Qdrant** là lõi bắt buộc để chứng minh bài toán Polyglot + Hybrid Search + Dual-write/Outbox. Thành phần **Neo4j** có thể đặt làm *module mở rộng*: nếu còn thời gian thì bật thêm container Neo4j để so với Recursive CTE của PostgreSQL; nếu thời gian gấp, chỉ cần 3 hệ ở Kiến trúc B đã quá đủ thuyết phục.

---

## 4. Nguồn dữ liệu & Nguyên tắc thu thập có trách nhiệm

- **Nguồn nội dung chính:** Công báo điện tử (`congbao.chinhphu.vn`) — kiểm tra thực tế `robots.txt` cho phép `Allow: /`, có kênh RSS văn bản mới (`/cac-van-ban-moi-ban-hanh.rss`), cho phép tải bản DOCX/PDF chính thức và có sẵn **Văn bản hợp nhất (VBHN)** làm chuẩn đối chiếu.
- **Nguồn tín hiệu cập nhật bổ trợ:** `sitemap.xml` công khai của `vbpl.vn` (đọc thẻ `<lastmod>` để phát hiện biến động, tuyệt đối **không** gọi các endpoint `/api/` bị cấm trong `robots.txt`).
- **Quy tắc kỹ thuật bắt buộc trong Ingestion:**
  - Giới hạn tần suất (Rate limiting: tối đa 1 request / 2–3 giây), cài đặt `User-Agent` minh bạch cho mục đích học tập/nghiên cứu.
  - Lưu trữ bất biến file gốc vào tầng Bronze (MinIO / Local Object Store) kèm mã băm `SHA-256` để pipeline có tính **idempotent** (chạy lại nhiều lần không tải trùng, không sinh bản ghi rác).

---

## 5. Stack công nghệ đề xuất

- **Ngôn ngữ & API:** Python 3.11+, FastAPI, Pydantic.
- **Xử lý tiếng Việt & Embedding:** `python-docx` (bóc tách DOCX), `pyvi` hoặc `underthesea` (tách từ tiếng Việt), mô hình embedding đa ngữ/tiếng Việt nhẹ chạy tốt trên CPU/GPU cá nhân (`bkai-foundation-models/vietnamese-bi-encoder` hoặc `BAAI/bge-m3` / `intfloat/multilingual-e5-small`).
- **Điều phối pipeline (Orchestration):** **Dagster** (dùng `@asset`, `@sensor` theo dõi RSS, `@asset_check` kiểm định chất lượng dữ liệu).
- **Hạ tầng lưu trữ (Docker Compose):** PostgreSQL 16 (cài sẵn `pgvector`), MinIO, OpenSearch, Qdrant, (tuỳ chọn) Neo4j.

> [!NOTE]
> **Ghi chú mở cho Môn 4 (nếu sau này cần):** Bảng `legal_documents`, `legal_units` (Điều/Khoản/Điểm) và `legal_amendments` trong PostgreSQL ở đề tài này nên được thiết kế chuẩn hoá sạch ngay từ đầu. Nếu cuối kỳ bạn muốn phát triển Môn 4 từ cùng miền dữ liệu này, bạn có thể đào sâu riêng phần lý thuyết chuẩn hoá, 3 chiến lược lưu lịch sử sửa đổi và thuật toán tự động hợp nhất văn bản mà không phải thu thập lại dữ liệu.
