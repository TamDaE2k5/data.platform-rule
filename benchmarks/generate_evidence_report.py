"""Strict evidence report generator — fails loudly if real TN1–TN4 artifacts are missing or mocked."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from config import get_settings


def _load_real_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(
            f"Required empirical evidence file missing: {path}. "
            "Run the benchmark suite against the live stack first."
        )
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("is_mock") is True:
        raise ValueError(
            f"Refusing to generate EVIDENCE_REPORT.md from mock data in {path}."
        )
    return data


def generate_report(results_dir: Path) -> Path:
    tn1 = _load_real_json(results_dir / "tn1_quality.json")
    tn2 = _load_real_json(results_dir / "tn2_latency_qps.json")
    tn3 = _load_real_json(results_dir / "tn3_sync_lag.json")
    tn4 = _load_real_json(results_dir / "tn4_resources.json")

    lines: list[str] = [
        "# Báo Cáo Minh Chứng Thực Nghiệm — Môn Hệ Thống Dữ Liệu (`DAE1411`)",
        "",
        "> **Miền dữ liệu:** Pháp luật Thuế & Hóa đơn điện tử Việt Nam (Công báo điện tử `congbao.chinhphu.vn`)",
        f"> **Mô hình embedding:** `{tn1.get('embedding_model', 'unknown')}` | **Số câu hỏi kiểm thử TN1:** `{tn1.get('question_count')}`",
        "",
    ]

    ingest_path = results_dir / "ingestion_summary.json"
    if ingest_path.exists():
        ing = _load_real_json(ingest_path)
        c = ing["counts"]
        lines.extend([
            "## Tổng quan dữ liệu thật đã thu thập (Bronze → Silver → Gold)",
            "",
            f"- **Văn bản thật:** `{c['documents']}` | **Đơn vị Điều/Khoản/Điểm:** `{c['units']}` | **Phiên bản hiệu lực (PG / OS / Qdrant):** `{c['unit_versions_postgres']}` / `{c['unit_versions_opensearch']}` / `{c['unit_versions_qdrant']}`",
            f"- **Phiên bản lịch sử đã đóng hiệu lực:** `{c['unit_versions_closed_historical']}` | **Cạnh đồ thị dẫn chiếu:** `{c['citations']}` | **MinIO artifacts:** `{c['raw_artifacts_minio']}`",
            f"- **Định dạng file gốc:** `{ing.get('file_formats')}` | **Nguồn trích ngày hiệu lực:** `{ing.get('effective_date_sources')}`",
            "",
            "| Kiểm định chất lượng (Data Quality) | Kết quả | Chi tiết |",
            "|:---|:---:|:---|",
        ])
        for name, res in ing.get("quality_checks", {}).items():
            badge = "PASS" if res["passed"] else "FAIL"
            lines.append(f"| `{name}` | **{badge}** | {res['summary']} |")
        lines.append("")

    lines.extend([
        "## TN1. Chất lượng truy xuất & Lọc hiệu lực thời gian",
        "",
        "| Kiến trúc | Chế độ | Recall@5 | Recall@10 | MRR@10 | Tỷ lệ trả điều khoản hết hiệu lực (%) |",
        "|:---|:---|---:|---:|---:|---:|",
    ])
    for arch in ("arch_a", "arch_b"):
        for mode, stats in tn1["results"][arch].items():
            lines.append(
                f"| `{arch}` | `{mode}` | {stats['recall_at_5']:.4f} | "
                f"{stats['recall_at_10']:.4f} | {stats['mrr_at_10']:.4f} | "
                f"{stats['expired_return_rate_pct']:.2f}% |"
            )

    if tn1.get("temporal_amended_subset"):
        lines.extend([
            "",
            f"### Nhóm câu hỏi sửa đổi/thay thế theo thời gian (`n={tn1.get('temporal_amended_count', 0)}`)",
            "",
            "| Kiến trúc | Chế độ | Recall@5 | MRR@10 | Hết hiệu lực (%) |",
            "|:---|:---|---:|---:|---:|",
        ])
        for arch in ("arch_a", "arch_b"):
            for mode, stats in tn1["temporal_amended_subset"].get(arch, {}).items():
                lines.append(
                    f"| `{arch}` | `{mode}` | {stats['recall_at_5']:.4f} | "
                    f"{stats['mrr_at_10']:.4f} | {stats['expired_return_rate_pct']:.2f}% |"
                )

    lines.extend([
        "",
        f"## TN2. Hiệu năng truy vấn (corpus = `{tn2['corpus_size']:,}` đoạn)",
        "",
        "| Kiến trúc | Workload | Concurrency | p50 (ms) | p95 (ms) | p99 (ms) | QPS | Errors |",
        "|:---|:---|---:|---:|---:|---:|---:|---:|",
    ])
    for arch in ("arch_a", "arch_b"):
        for mode, conc_map in tn2["results"][arch].items():
            for conc, stats in conc_map.items():
                lines.append(
                    f"| `{arch}` | `{mode}` | {conc} | {stats['p50']:.2f} | "
                    f"{stats['p95']:.2f} | {stats['p99']:.2f} | {stats['qps']:.2f} | {stats['errors']} |"
                )

    scale_50k = results_dir / "tn2_latency_qps_scale_50k.json"
    if scale_50k.exists():
        tn2s = _load_real_json(scale_50k)
        lines.extend([
            "",
            f"### TN2 Scale Tier (`corpus = {tn2s['corpus_size']:,}` đoạn, gắn cờ `is_synthetic=true`)",
            "",
            "| Kiến trúc | Workload | Concurrency | p50 (ms) | p95 (ms) | p99 (ms) | QPS | Errors |",
            "|:---|:---|---:|---:|---:|---:|---:|---:|",
        ])
        for arch in ("arch_a", "arch_b"):
            for mode, conc_map in tn2s["results"][arch].items():
                for conc, stats in conc_map.items():
                    lines.append(
                        f"| `{arch}` | `{mode}` | {conc} | {stats['p50']:.2f} | "
                        f"{stats['p95']:.2f} | {stats['p99']:.2f} | {stats['qps']:.2f} | {stats['errors']} |"
                    )

    explain_path = results_dir / "tn2_explain_plans.txt"
    if explain_path.exists():
        excerpt = "\n".join(explain_path.read_text(encoding="utf-8").splitlines()[:60])
        lines.extend([
            "",
            "### Trích đoạn PostgreSQL `EXPLAIN (ANALYZE, BUFFERS)` (Kiến trúc A)",
            "",
            "```text",
            excerpt,
            "```",
        ])

    ft = tn3.get("fault_tolerance_test", {})
    lines.extend([
        "",
        "## TN3. Độ tươi dữ liệu & Cửa sổ bất nhất (Consistency)",
        "",
        f"- **Số điều khoản sửa đổi đồng thời:** `{tn3['amended_clauses']}` (`{tn3['emitted_outbox_events']}` outbox events)",
        f"- **Kiến trúc A (ACID Commit):** `{tn3['arch_a_acid_commit_ms']} ms` | Cửa sổ bất nhất: **`0.0 ms`**",
        f"- **Kiến trúc B (Outbox):** OpenSearch sync `{tn3['arch_b_opensearch_sync_ms']} ms`, Qdrant sync `{tn3['arch_b_qdrant_sync_ms']} ms`",
        f"- **Inconsistency Window (p50 / p95 / max):** `{tn3['inconsistency_window_ms']['p50']}` / `{tn3['inconsistency_window_ms']['p95']}` / `{tn3['inconsistency_window_ms']['max']}` ms",
        f"- **Split-brain reads observed:** Arch A = `{tn3['reader_observations']['arch_a_split_brain']}` | Arch B = `{tn3['reader_observations']['arch_b_split_brain']}`",
        f"- **Outbox fault-tolerance test:** injected failures = `{ft.get('injected_failures', 'n/a')}`, recovery synced = `{ft.get('recovery_synced', 'n/a')}`, failed after retry = `{ft.get('recovery_failed', 'n/a')}`",
        f"- **Zero lost events:** `{tn3['zero_lost_events']}`",
        "",
        "## TN4. Chi phí tài nguyên & Độ phức tạp vận hành",
        "",
        f"- **RAM Kiến trúc A (PostgreSQL only):** `{tn4['ram_comparison_mb']['arch_a_postgres_only']} MB` (`{tn4['operational_complexity']['arch_a_containers']}` container)",
        f"- **RAM Kiến trúc B (Polyglot):** `{tn4['ram_comparison_mb']['arch_b_polyglot_total']} MB` (`{tn4['operational_complexity']['arch_b_containers']}` containers)",
        f"- **PostgreSQL storage:** DB=`{tn4['storage']['postgres_mb']['db_mb']} MB` | HNSW=`{tn4['storage']['postgres_mb']['hnsw_mb']} MB` | GIN=`{tn4['storage']['postgres_mb']['gin_mb']} MB` | GiST=`{tn4['storage']['postgres_mb']['gist_mb']} MB`",
        f"- **OpenSearch index storage:** `{tn4['storage']['opensearch_index_mb']} MB`",
        f"- **Qdrant collection info:** `{tn4['storage']['qdrant_collection']}`",
        f"- **SLOC (phần lưu trữ/đồng bộ/truy xuất):** Arch A = `{tn4['operational_complexity']['arch_a_sloc']}` | Arch B = `{tn4['operational_complexity']['arch_b_sloc']}`",
    ])

    out_path = results_dir / "EVIDENCE_REPORT.md"
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out_path


def main() -> None:
    cfg = get_settings()
    out = generate_report(cfg.results_dir)
    print(f"Generated empirical report -> {out}")


if __name__ == "__main__":
    main()
