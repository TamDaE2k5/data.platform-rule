"""TN4: Resource consumption (RAM, Disk, containers) & operational complexity (SLOC)."""

from __future__ import annotations

import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import matplotlib.pyplot as plt
import psycopg

from config import PROJECT_ROOT, get_settings


def _parse_mem_mb(raw: str) -> float:
    token = raw.split("/")[0].strip().upper()
    if token.endswith("GIB"):
        return float(token[:-3]) * 1024.0
    if token.endswith("MIB"):
        return float(token[:-3])
    if token.endswith("KIB"):
        return float(token[:-3]) / 1024.0
    if token.endswith("GB"):
        return float(token[:-2]) * 1000.0
    if token.endswith("MB"):
        return float(token[:-2])
    return 0.0


def _count_sloc(rel_paths: list[str]) -> int:
    total = 0
    for rel in rel_paths:
        p = PROJECT_ROOT / rel
        if not p.exists():
            continue
        for line in p.read_text(encoding="utf-8").splitlines():
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and not stripped.startswith("--"):
                total += 1
    return total


def _collect_docker_stats() -> list[dict[str, Any]]:
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    rows: list[dict[str, Any]] = []
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        obj = json.loads(line)
        name = obj.get("Name", "")
        if name.startswith("dp-"):
            rows.append(
                {
                    "container": name,
                    "mem_usage_raw": obj.get("MemUsage", ""),
                    "mem_mb": round(_parse_mem_mb(obj.get("MemUsage", "")), 2),
                    "cpu_perc": obj.get("CPUPerc", ""),
                }
            )
    return rows


def _plot_tn4(report: dict[str, Any], out_path: Path) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
    c_names = [c["container"] for c in report["containers"]]
    c_mem = [c["mem_mb"] for c in report["containers"]]
    axes[0].bar(c_names, c_mem, color="#1f77b4")
    axes[0].set_title("TN4: Container RAM Usage (MB)")
    axes[0].tick_params(axis="x", rotation=20)
    axes[0].grid(axis="y", alpha=0.3)

    axes[1].bar(
        ["Arch A (PG only)", "Arch B (Polyglot + Outbox)"],
        [report["operational_complexity"]["arch_a_sloc"], report["operational_complexity"]["arch_b_sloc"]],
        color=["#2ca02c", "#ff7f0e"],
    )
    axes[1].set_title("TN4: Serving & Sync Code Volume (SLOC)")
    axes[1].grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def main() -> None:
    cfg = get_settings()
    containers = _collect_docker_stats()
    arch_a_ram = sum(c["mem_mb"] for c in containers if c["container"] == "dp-postgres")
    arch_b_ram = sum(
        c["mem_mb"]
        for c in containers
        if c["container"] in {"dp-postgres", "dp-opensearch", "dp-qdrant", "dp-neo4j"}
    )

    pg_sizes: dict[str, float] = {}
    with psycopg.connect(cfg.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    pg_database_size(current_database()) / (1024.0 * 1024.0) AS db_mb,
                    pg_total_relation_size('legal_unit_versions') / (1024.0 * 1024.0) AS versions_total_mb,
                    pg_indexes_size('legal_unit_versions') / (1024.0 * 1024.0) AS versions_indexes_mb,
                    pg_relation_size('idx_luv_embedding_hnsw') / (1024.0 * 1024.0) AS hnsw_mb,
                    pg_relation_size('idx_luv_tsv_gin') / (1024.0 * 1024.0) AS gin_mb,
                    pg_relation_size('idx_luv_valid_period_gist') / (1024.0 * 1024.0) AS gist_mb
                """
            )
            row = cur.fetchone()
            names = ["db_mb", "versions_total_mb", "versions_indexes_mb", "hnsw_mb", "gin_mb", "gist_mb"]
            pg_sizes = {k: round(float(v), 3) for k, v in zip(names, row)}

    os_store_mb = 0.0
    try:
        r = httpx.get(f"{cfg.opensearch_url}/{cfg.opensearch_index}/_stats/store", timeout=5.0)
        if r.status_code == 200:
            bytes_sz = r.json()["indices"][cfg.opensearch_index]["total"]["store"]["size_in_bytes"]
            os_store_mb = round(bytes_sz / (1024.0 * 1024.0), 3)
    except Exception:
        pass

    qd_info: dict[str, Any] = {}
    try:
        r = httpx.get(f"{cfg.qdrant_url}/collections/{cfg.qdrant_collection}", timeout=5.0)
        if r.status_code == 200:
            res = r.json().get("result", {})
            qd_info = {
                "points_count": res.get("points_count"),
                "indexed_vectors_count": res.get("indexed_vectors_count"),
                "status": res.get("status"),
            }
    except Exception:
        pass

    report = {
        "benchmark": "TN4_resource_and_complexity",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "is_mock": False,
        "containers": containers,
        "ram_comparison_mb": {
            "arch_a_postgres_only": round(arch_a_ram, 2),
            "arch_b_polyglot_total": round(arch_b_ram, 2),
        },
        "storage": {
            "postgres_mb": pg_sizes,
            "opensearch_index_mb": os_store_mb,
            "qdrant_collection": qd_info,
        },
        "operational_complexity": {
            "arch_a_containers": 1,
            "arch_b_containers": len([c for c in containers if c["container"] in {"dp-postgres", "dp-opensearch", "dp-qdrant", "dp-neo4j"}]),
            "arch_a_sloc": _count_sloc(["sql/02_indexes_arch_a.sql", "serving/arch_a_retriever.py"]),
            "arch_b_sloc": _count_sloc(["pipeline/sync_polyglot.py", "serving/arch_b_retriever.py", "serving/graph_neo4j.py"]),
        },
    }
    cfg.results_dir.mkdir(parents=True, exist_ok=True)
    out_json = cfg.results_dir / "tn4_resources.json"
    out_json.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    _plot_tn4(report, cfg.results_dir / "tn4_resources.png")
    print(f"Saved TN4 -> {out_json}")


if __name__ == "__main__":
    main()
