"""Minimal Streamlit UI comparing Architecture A vs Architecture B side by side."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import httpx
import streamlit as st

API_BASE = "http://localhost:8000"
RESULTS_DIR = Path(__file__).resolve().parent.parent / "results"


def render_hits(hits: list[dict]) -> None:
    if not hits:
        st.info("No matching units returned.")
        return
    for rank, h in enumerate(hits, start=1):
        badge = "CÒN HIỆU LỰC" if h.get("is_valid_at_query_date") else "HẾT HIỆU LỰC"
        color = "green" if h.get("is_valid_at_query_date") else "red"
        with st.container(border=True):
            st.markdown(
                f"**#{rank} {h['doc_number']} — {h['unit_label']}**  "
                f":{color}[{badge}]  |  score=`{h['score']:.4f}`"
            )
            st.caption(
                f"Hiệu lực: `{h.get('valid_from')}` → `{h.get('valid_to') or '∞'}`  |  "
                f"Path: `{h.get('hierarchy_path')}`"
            )
            st.write(h.get("content_text", "")[:500])


def main() -> None:
    st.set_page_config(page_title="DAE1411 — Arch A vs Arch B", layout="wide")
    st.title("So sánh Kiến trúc A (PostgreSQL All-in-One) vs Kiến trúc B (Polyglot)")
    st.caption("Miền dữ liệu: Pháp luật Thuế & Hóa đơn điện tử Việt Nam")

    tab_search, tab_evidence = st.tabs(["Truy vấn đối chứng", "Bằng chứng thực nghiệm (TN1–TN4)"])

    with tab_search:
        col_q, col_d, col_m = st.columns([3, 1, 1])
        query = col_q.text_input(
            "Câu hỏi pháp luật",
            value="Mức thuế suất thuế giá trị gia tăng 8% áp dụng cho nhóm hàng hóa dịch vụ nào?",
        )
        as_of = col_d.date_input("Ngày tra cứu (as_of_date)", value=date(2024, 8, 15))
        mode = col_m.selectbox(
            "Chế độ truy vấn",
            ["hybrid_temporal", "hybrid_no_temporal", "bm25", "vector"],
        )
        top_k = st.slider("Top-K", min_value=3, max_value=20, value=5)

        if st.button("Chạy so sánh", type="primary"):
            try:
                resp = httpx.post(
                    f"{API_BASE}/compare",
                    json={
                        "query": query,
                        "as_of_date": as_of.isoformat(),
                        "mode": mode,
                        "top_k": top_k,
                    },
                    timeout=30.0,
                )
                resp.raise_for_status()
                data = resp.json()
            except Exception as exc:
                st.error(f"Không gọi được API {API_BASE}: {exc}")
                return

            st.metric("Jaccard@K (Arch A ∩ Arch B)", f"{data['jaccard_at_k']:.2f}")
            ca, cb = st.columns(2)
            with ca:
                st.subheader("Kiến trúc A — PostgreSQL All-in-One")
                lat_a = data["arch_a"]["latency"]
                st.metric("Total Latency", f"{lat_a['total_ms']:.1f} ms")
                render_hits(data["arch_a"]["hits"])
            with cb:
                st.subheader("Kiến trúc B — OpenSearch + Qdrant + PG")
                lat_b = data["arch_b"]["latency"]
                st.metric(
                    "Total Latency",
                    f"{lat_b['total_ms']:.1f} ms",
                    help=(
                        f"OS={lat_b.get('opensearch_ms')}ms | Qdrant={lat_b.get('qdrant_ms')}ms | "
                        f"RRF={lat_b.get('rrf_ms')}ms | PG={lat_b.get('pg_hydrate_ms')}ms"
                    ),
                )
                if data["arch_b"].get("split_brain_detected"):
                    st.warning("Phát hiện split-brain / chênh lệch nhất quán cuối cùng giữa OS/Qdrant và PG.")
                render_hits(data["arch_b"]["hits"])

    with tab_evidence:
        report_path = RESULTS_DIR / "EVIDENCE_REPORT.md"
        if report_path.exists():
            st.markdown(report_path.read_text(encoding="utf-8"))
        else:
            st.info("Chưa có báo cáo thực nghiệm. Hãy chạy `bash scripts/run_all_benchmarks.sh` sau khi khởi động hệ thống.")
        for fname in ("tn1_quality.png", "tn2_latency_qps.png", "tn3_sync_lag.png", "tn4_resources.png"):
            fpath = RESULTS_DIR / fname
            if fpath.exists():
                st.image(str(fpath), caption=fname, use_container_width=True)


if __name__ == "__main__":
    main()
