# Kế Hoạch Triển Khai & Thiết Kế Thực Nghiệm — Môn Hệ Thống Dữ Liệu (`DAE1411`)

---

## 1. Cấu trúc thư mục dự án dự kiến

Khi bắt tay vào code, tạo thư mục mã nguồn ngay trong `He_Thong_Du_Lieu/` theo cấu trúc sau:

```text
He_Thong_Du_Lieu/
├── plan/
│   ├── 01_dinh_huong_ky_thuat.md
│   └── 02_ke_hoach_va_thuc_nghiem.md
├── docker-compose.yml          # Postgres(pgvector), MinIO, OpenSearch, Qdrant, (Neo4j)
├── sql/
│   ├── 01_schema_core.sql      # Bảng văn bản, điều khoản, daterange, exclusion constraint
│   └── 02_indexes_arch_a.sql   # HNSW, GIN full-text, index đồ thị dẫn chiếu
├── pipeline/                   # Dagster project
│   ├── sensors.py              # Đọc RSS Công báo & lọc đúng 1 nhánh luật
│   ├── parsers.py              # Tách Chương/Điều/Khoản/Điểm, trích ngày hiệu lực & dẫn chiếu
│   ├── quality_checks.py       # Asset checks: kiểm tra thiếu ngày, trùng hiệu lực, đứt cây
│   └── sync_polyglot.py        # Outbox worker đồng bộ từ Postgres sang OpenSearch & Qdrant
├── serving/
│   ├── arch_a_retriever.py     # Hybrid search (BM25 + pgvector RRF) + lọc ngày trên 1 Postgres
│   ├── arch_b_retriever.py     # Hybrid search gọi song song OpenSearch + Qdrant + Postgres
│   └── api.py                  # FastAPI endpoint phục vụ truy vấn có tham số as_of_date
└── benchmarks/
    ├── eval_questions.json     # 50-100 câu hỏi thực tế của nhánh luật kèm điều khoản đáp án & mốc ngày
    ├── run_latency_qps.py      # Đo p50/p95, QPS, RAM/Disk giữa Kiến trúc A và B
    └── run_sync_lag.py         # Đo độ tươi dữ liệu & inconsistency window khi cập nhật văn bản
```

---

## 2. Lộ trình triển khai 5 giai đoạn (từ MVP ăn chắc điểm → Hoàn chỉnh)

### Giai đoạn 1 — Chốt nhánh luật & Xây dựng bộ thu thập + bóc tách (Tuần 1–2)
- Chọn dứt điểm **1 nhánh luật** (khuyên dùng: **Thuế & Hóa đơn** hoặc **Lao động – BHXH**).
- Lập danh sách 3–5 Luật gốc làm hạt giống + thu thập khoảng **100–250 văn bản** (DOCX từ Công báo) thuộc nhánh đó lưu vào MinIO.
- Viết bộ `parsers.py` tách cấu trúc `Chương → Điều → Khoản → Điểm`, trích xuất metadata (số hiệu, ngày ban hành, ngày có hiệu lực) và regex bắt các cụm *"sửa đổi, bổ sung Điều...", "bãi bỏ Khoản...", "thay thế Nghị định..."*.
- **Xử lý lỗi dữ liệu thực tế:** RSS Công báo bỏ trống thẻ `<title>` (lấy từ `<description>`), một số trang thiếu trường ngày hiệu lực ở metadata ngoài (phải bóc từ Điều cuối *"Hiệu lực thi hành"* trong thân DOCX).

### Giai đoạn 2 — Dựng Kiến trúc A: PostgreSQL All-in-one (Tuần 3)
- Thiết kế schema PostgreSQL có quản lý khoảng thời gian hiệu lực `valid_period daterange` và ràng buộc `EXCLUDE USING gist` không cho phép 2 phiên bản của cùng một đơn vị điều khoản chồng lấp hiệu lực.
- Sinh vector embedding cho từng Khoản/Điều, đánh chỉ mục `pgvector` (HNSW) và chỉ mục tìm kiếm toàn văn tiếng Việt (`tsvector` + GIN).
- Viết truy vấn **Hybrid Search kết hợp Reciprocal Rank Fusion (RRF)** kèm điều kiện lọc hiệu lực tại thời điểm truy vấn (`valid_period @> :as_of_date`) ngay trong SQL.

### Giai đoạn 3 — Điều phối Pipeline tự động với Dagster (Tuần 4)
- Đóng gói bước thu thập → bóc tách → kiểm định chất lượng (`asset_check`) → sinh embedding → cập nhật DB thành đồ thị tài sản dữ liệu (Software-Defined Assets) trên **Dagster**.
- Cài đặt `@sensor` quét RSS Công báo định kỳ: khi phát hiện văn bản sửa đổi mới thuộc nhánh luật, tự động đóng `valid_to` của phiên bản điều khoản cũ và chèn phiên bản mới.

### Giai đoạn 4 — Dựng Kiến trúc B: Polyglot & Đồng bộ Outbox (Tuần 5)
- Dựng OpenSearch (cấu hình phân tích từ tiếng Việt) và Qdrant (lưu vector kèm payload `doc_id`, `unit_id`, `valid_from`, `valid_to`).
- Cài đặt bảng `outbox_events` trong PostgreSQL và worker đồng bộ sang OpenSearch + Qdrant (đảm bảo khi một hệ đích tạm ngừng, worker retry mà không mất sự kiện).
- Viết `arch_b_retriever.py` truy vấn song song (`asyncio.gather`) OpenSearch + Qdrant, hợp nhất kết quả bằng RRF và đối chiếu metadata từ PostgreSQL.
- *(Tuỳ chọn nếu dư thời gian)* Bật thêm Neo4j so sánh truy vấn đồ thị dẫn chiếu nhiều bước với Recursive CTE trên PostgreSQL.

### Giai đoạn 5 — Thực nghiệm, Benchmark & Viết báo cáo (Tuần 6)
- Xây dựng bộ **50–80 câu hỏi kiểm thử** của nhánh luật đã chọn (trong đó tối thiểu 20 câu hỏi liên quan đến điều khoản **đã từng bị sửa đổi/thay thế** qua các năm).
- Chạy 4 kịch bản thực nghiệm bên dưới, xuất biểu đồ và tổng kết khuyến nghị kiến trúc.

---

## 3. Thiết kế 4 kịch bản thực nghiệm (ăn điểm kỹ thuật)

| Thực nghiệm | Cách tiến hành | Chỉ số đo lường (Metrics) | Ý nghĩa kết luận |
|:---|:---|:---|:---|
| **TN1. Chất lượng truy xuất & Lọc hiệu lực thời gian** | Chạy bộ câu hỏi kiểm thử ở 4 cấu hình: (1) Chỉ BM25, (2) Chỉ Vector, (3) Hybrid RRF không lọc thời gian, (4) **Hybrid RRF + lọc thời gian hiệu lực**. | `Recall@5`, `Recall@10`, `MRR@10`, và **Tỷ lệ trả về điều khoản hết hiệu lực (%)**. | Chứng minh giá trị thực tiễn cốt lõi: tại sao hệ hỏi đáp pháp luật bắt buộc phải có nền tảng dữ liệu quản lý phiên bản thời gian. |
| **TN2. Hiệu năng truy vấn: Kiến trúc A vs. Kiến trúc B** | Bắn tải truy vấn đồng thời (1, 10, 50 concurrent users) cho 3 loại workload: tìm kiếm từ khóa, tìm kiếm vector+lọc ngày, và Hybrid RRF. *(Có thể nhân bản dữ liệu giả lập lên mức 50k → 200k → 500k đoạn để thấy điểm gãy).* | `Latency p50`, `Latency p95` (ms), `Throughput (QPS)`. | Tìm ra ngưỡng quy mô mà PostgreSQL All-in-one còn đáp ứng tốt và khi nào Polyglot (Qdrant + OpenSearch) bắt đầu vượt trội. |
| **TN3. Độ tươi dữ liệu & Cửa sổ bất nhất (Consistency)** | Giả lập Công báo phát hành 1 Thông tư sửa đổi 30 điều khoản trong lúc hệ thống đang chịu tải đọc. | **Data Freshness** (tổng thời gian pipeline), **Inconsistency Window (ms)** (khoảng thời gian OpenSearch đã có bản mới nhưng Qdrant chưa có ở Kiến trúc B vs. `0 ms` nhờ ACID ở Kiến trúc A). | Bằng chứng định lượng sắc bén về đánh đổi giữa tính nhất quán giao dịch (Kiến trúc A) và nhất quán cuối cùng (Kiến trúc B). |
| **TN4. Chi phí tài nguyên & Độ phức tạp vận hành** | Đo tài nguyên tiêu thụ của các container ở trạng thái nghỉ và dưới tải. | Tổng `RAM (MB)`, `Disk (MB)` cho chỉ mục, số container, số dòng code đồng bộ/xử lý lỗi. | Đưa ra bảng quyết định thực tế cho kỹ sư dữ liệu khi lựa chọn nền tảng. |

---

## 4. Rủi ro kỹ thuật & Cách phòng tránh

1. **Rủi ro sa đà vào làm giao diện Chatbot/LLM:**
   - *Phòng tránh:* Đây là môn **Hệ thống dữ liệu**, không phải môn NLP/Web. Chỉ cần một API FastAPI hoặc trang Streamlit tối giản hiển thị kết quả điều khoản tìm được ở 2 kiến trúc kèm thời gian phản hồi và trạng thái hiệu lực. Không tốn thời gian tinh chỉnh prompt LLM.
2. **Văn bản cũ chỉ có file PDF scan (ảnh), không có DOCX:**
   - *Phòng tránh:* Ưu tiên nhánh luật hiện hành từ giai đoạn 2015–nay (trên Công báo hầu hết đều có file `.doc`/`.docx` hoặc HTML sạch). Bỏ qua OCR để không lệch trọng tâm môn học; những trường hợp đặc biệt có thể lấy từ Văn bản hợp nhất (`.docx`).
3. **Tràn RAM laptop khi chạy cùng lúc Postgres + OpenSearch + Qdrant + Dagster + Model Embedding:**
   - *Phòng tránh:* Giới hạn JVM Heap của OpenSearch trong `docker-compose.yml` (`OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m`), chạy bước sinh embedding theo batch nhỏ và tách riêng thời điểm chạy pipeline với thời điểm bắn tải benchmark QPS.
