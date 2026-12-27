"""Offline validation of Dagster Definitions graph (assets, checks, jobs, sensors)."""

from __future__ import annotations

from pipeline.definitions import defs


def test_dagster_definitions_load_offline():
    asset_keys = {k.to_user_string() for k in defs.get_repository_def().assets_defs_by_key.keys()}
    assert {
        "discovered_candidates",
        "bronze_documents",
        "parsed_legal_units",
        "embedded_unit_versions",
        "arch_a_postgres_load",
        "arch_b_polyglot_sync",
    }.issubset(asset_keys)

    sensor_names = {s.name for s in defs.sensors or []}
    assert {"congbao_rss_sensor", "vbpl_sitemap_sensor"}.issubset(sensor_names)

    check_defs = list(defs.asset_checks or [])
    assert len(check_defs) == 4
