"""Dagster Definitions entrypoint (loads cleanly offline with zero DB/network calls)."""

from __future__ import annotations

from dagster import Definitions, define_asset_job

from pipeline.assets import (
    arch_a_postgres_load,
    arch_b_polyglot_sync,
    bronze_documents,
    check_embeddings_quality,
    check_parsed_effective_dates,
    check_parsed_tree_integrity,
    check_sync_parity,
    discovered_candidates,
    embedded_unit_versions,
    parsed_legal_units,
)
from pipeline.sensors import congbao_rss_sensor, vbpl_sitemap_sensor

ALL_ASSETS = [
    discovered_candidates,
    bronze_documents,
    parsed_legal_units,
    embedded_unit_versions,
    arch_a_postgres_load,
    arch_b_polyglot_sync,
]

ALL_ASSET_CHECKS = [
    check_parsed_effective_dates,
    check_parsed_tree_integrity,
    check_embeddings_quality,
    check_sync_parity,
]

legal_ingest_job = define_asset_job(
    name="legal_ingest_job",
    selection=ALL_ASSETS,
    description="End-to-end Tax & E-Invoicing legal document ingestion -> Arch A -> Arch B sync.",
)

defs = Definitions(
    assets=ALL_ASSETS,
    asset_checks=ALL_ASSET_CHECKS,
    jobs=[legal_ingest_job],
    sensors=[congbao_rss_sensor, vbpl_sitemap_sensor],
)
