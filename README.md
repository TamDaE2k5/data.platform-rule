# Nền Tảng Dữ Liệu Pháp Luật Việt Nam — `DAE1411`

So sánh thực nghiệm **Kiến trúc A (PostgreSQL All-in-One)** và **Kiến trúc B (Polyglot Persistence: PostgreSQL + OpenSearch + Qdrant + tuỳ chọn Neo4j)** trên miền dữ liệu **Pháp luật Thuế & Hóa đơn điện tử Việt Nam**.

> [!IMPORTANT]
> **Trạng thái hiện tại:** Toàn bộ khung mã nguồn, schema, pipeline Dagster, serving API, UI so sánh, benchmark suite (TN1–TN4) và bộ unit test offline đã được xây dựng đầy đủ. **Chưa khởi động Docker container và chưa chạy benchmark thực tế** để nhường tài nguyên máy cho dự án `DataCommunication`.

---

## Cấu trúc dự án

```text
DataPlatforms/mvp/
├── plan/                       # Định hướng & kế hoạch thực nghiệm gốc
├── docker-compose.yml          # dp-postgres(pgvector), dp-minio, dp-opensearch, dp-qdrant, (profile: graph -> dp-neo4j)
├── pyproject.toml              # uv + CPU-only PyTorch + Dagster + FastAPI + clients
├── config.py                   # pydantic-settings cấu hình tập trung
├── Makefile                    # Lệnh tắt khởi động / ingest / sync / benchmark
├── sql/
│   ├── 01_schema_core.sql      # Normalized schema, daterange EXCLUDE USING gist, outbox_events
│   └── 02_indexes_arch_a.sql   # HNSW, GIN(tsv), GiST(daterange), partial outbox indexes
├── pipeline/
│   ├── storage.py              # MinIO Bronze + Local offline storage (SHA-256)
│   ├── seed_catalog.py         # Tập hạt giống 28 văn bản Thuế & Hóa đơn + endpoints Công báo
│   ├── domain_filter.py        # Lọc 2 tầng: seed/citation hop <= 2 + issuer + keywords - noise
│   ├── crawler.py              # RSS (fallback description), thuoctinh, luocdo, DOCX->PDF fallback, vbpl robots guard
│   ├── parsers.py              # Tách Chương/Mục/Điều/Khoản/Điểm, ngày hiệu lực, dẫn chiếu, pyvi
│   ├── embedder.py             # Lazy CPU sentence-transformers + test-only mock flag
│   ├── db_loader.py            # Transactional ACID loader + amendment batch + outbox emission
│   ├── sync_polyglot.py        # Outbox worker (per-sink retry, timestamps đo TN3)
│   ├── quality_checks.py       # 5 kiểm định dữ liệu thuần Python
│   ├── sensors.py              # Dagster RSS & vbpl sitemap sensors
│   ├── assets.py               # Dagster Software-Defined Assets & @asset_check
│   └── definitions.py          # Dagster Definitions entrypoint
├── serving/
│   ├── models.py               # Pydantic schemas
│   ├── rrf.py                  # RRF & half-open temporal helper dùng chung
│   ├── arch_a_retriever.py     # Hybrid RRF + temporal filter + EXPLAIN + Recursive CTE (1 Postgres)
│   ├── arch_b_retriever.py     # Async parallel OpenSearch + Qdrant + RRF + PG hydrate
│   ├── graph_neo4j.py          # Module mở rộng Neo4j Cypher (tuỳ chọn)
│   ├── api.py                  # FastAPI (/health, /search, /compare, /graph/{doc_number})
│   └── ui.py                   # Streamlit đối chiếu song song A vs B
├── benchmarks/
│   ├── metrics.py              # Recall@K, MRR@10, Expired Return Rate, p50/p95/p99, inconsistency window
│   ├── eval_questions.json     # 60 câu hỏi thực tế Thuế & Hóa đơn (25 câu temporal_amended)
│   ├── build_and_verify_eval.py# Khớp câu hỏi với dữ liệu thật trong PostgreSQL
│   ├── scale_corpus.py         # Nhân bản có gắn cờ is_synthetic=true cho TN2 + --cleanup
│   ├── run_tn1_quality.py      # TN1: 4 chế độ x Arch A/B
│   ├── run_tn2_latency_qps.py  # TN2: concurrency 1/10/50 + EXPLAIN ANALYZE
│   ├── run_tn3_sync_lag.py     # TN3: Freshness & Inconsistency Window dưới tải đọc
│   ├── run_tn4_resources.py    # TN4: docker stats + PG/OS/Qdrant sizes + SLOC
│   └── generate_evidence_report.py # Từ chối xuất báo cáo nếu thiếu dữ liệu thật hoặc có cờ is_mock
├── scripts/
│   ├── bootstrap_db.py         # Chờ services, kiểm tra extensions, tạo MinIO/OS/Qdrant
│   ├── run_full_pipeline.py    # Chạy crawl -> MinIO -> parse -> embed -> PG -> OS/Qdrant
│   └── run_all_benchmarks.sh   # Chạy trọn bộ TN1 -> TN4 -> EVIDENCE_REPORT.md
└── tests/                      # Bộ unit test offline (không cần Docker/mạng)
```

---

## Nguyên tắc minh chứng trung thực (No Mock Evidence)

- Các script `run_tn1_quality.py`, `run_tn2_latency_qps.py`, `run_tn3_sync_lag.py` **từ chối chạy** nếu `EMBEDDING_BACKEND=mock`.
- `generate_evidence_report.py` **fail loudly** nếu thiếu bất kỳ file JSON thực nghiệm nào trong `results/` hoặc có trường `"is_mock": true`.
- `pipeline/crawler.py` tự động chặn các endpoint bị cấm trong `vbpl.vn/robots.txt` (`/api/`, `/Pages/`).
- Tất cả port sử dụng (`5432, 9000, 9001, 9200, 6333, 6334, 7474, 7687, 8000, 8501`) tách biệt hoàn toàn với `DataCommunication` (`6379, 7077, 8080, 8081, 29092`).

---

## Hướng dẫn chạy sau khi nhóm `DataCommunication` hoàn tất

```bash
cd DataPlatforms/mvp
cp .env.example .env

# 1. Khởi động hạ tầng lõi (hoặc `make up-graph` để bật thêm Neo4j)
make up

# 2. Chờ services sẵn sàng & khởi tạo schema/index/bucket
make bootstrap

# 3. Thu thập văn bản thật từ Công báo, bóc tách, sinh embedding CPU, nạp Arch A & sync Arch B
make ingest

# 4. Chạy trọn bộ thực nghiệm TN1 -> TN4 và xuất results/EVIDENCE_REPORT.md
make benchmark

# 5. (Tuỳ chọn) Mở API & giao diện so sánh
make api
make ui
# Hoặc mở Dagster UI:
make dagster
```
# data.platform-rule
# data.platform-rule
# data.platform-rule
# data.platform-rule
