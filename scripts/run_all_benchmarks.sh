#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "=== 1. Verifying evaluation ground truth against live PostgreSQL corpus ==="
uv run python benchmarks/build_and_verify_eval.py

echo "=== 2. Running TN1 (Retrieval Quality & Temporal Filter) ==="
uv run python benchmarks/run_tn1_quality.py

echo "=== 3. Running TN2 (Latency & QPS — base corpus) ==="
rm -f results/tn2_explain_plans.txt
uv run python benchmarks/run_tn2_latency_qps.py --concurrencies 1,10,50 --requests 60 --label base

echo "=== 4. Running TN2 scale tier 50k (with cleanup afterwards) ==="
uv run python benchmarks/scale_corpus.py --target 50000
uv run python benchmarks/run_tn2_latency_qps.py --concurrencies 1,10,50 --requests 60 --label scale_50k --include-synthetic
uv run python benchmarks/scale_corpus.py --cleanup

echo "=== 5. Running TN3 (Data Freshness & Inconsistency Window) ==="
uv run python benchmarks/run_tn3_sync_lag.py

echo "=== 6. Running TN4 (Resources & Operational Complexity) ==="
uv run python benchmarks/run_tn4_resources.py

echo "=== 7. Generating EVIDENCE_REPORT.md ==="
uv run python benchmarks/generate_evidence_report.py

echo "DONE. Review results/EVIDENCE_REPORT.md and results/*.png"
