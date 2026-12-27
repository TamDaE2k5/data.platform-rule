"""Dagster sensors for Cong Bao RSS feed and VBPL public sitemap.xml."""

from __future__ import annotations

import json
from typing import Any

from dagster import RunRequest, SensorEvaluationContext, SkipReason, sensor

from config import get_settings
from pipeline.crawler import CongBaoCrawler, parse_congbao_rss, parse_vbpl_sitemap
from pipeline.domain_filter import CandidateDocument, DomainFilter
from pipeline.seed_catalog import CONGBAO_RSS_URL, VBPL_SITEMAP_URL


def filter_new_rss_candidates(
    rss_xml: str,
    seen_guids: set[str],
    domain_filter: DomainFilter | None = None,
) -> tuple[list[dict[str, str]], set[str]]:
    """Pure helper: parse RSS, skip seen GUIDs, keep only Tax & E-Invoicing candidates."""
    dfilter = domain_filter or DomainFilter()
    items = parse_congbao_rss(rss_xml)
    accepted: list[dict[str, str]] = []
    updated_seen = set(seen_guids)

    for item in items:
        updated_seen.add(item.guid)
        if item.guid in seen_guids:
            continue
        decision = dfilter.evaluate(
            CandidateDocument(
                title=item.title,
                issuing_body="BỘ TÀI CHÍNH" if "btc" in item.link.lower() else "CHÍNH PHỦ",
            )
        )
        if decision.accepted:
            accepted.append(
                {
                    "url": item.link,
                    "title": item.title,
                    "guid": item.guid,
                    "reason": decision.reason,
                }
            )
    return accepted, updated_seen


def diff_sitemap_lastmod(
    sitemap_xml: str,
    previous_lastmod: dict[str, str],
) -> tuple[list[dict[str, str]], dict[str, str]]:
    """Pure helper: detect changed URLs strictly from vbpl.vn sitemap.xml <lastmod> tags."""
    entries = parse_vbpl_sitemap(sitemap_xml)
    updated: list[dict[str, str]] = []
    new_map = dict(previous_lastmod)
    for entry in entries:
        old_mod = previous_lastmod.get(entry.loc)
        curr_mod = entry.lastmod or ""
        new_map[entry.loc] = curr_mod
        if old_mod is None or curr_mod > old_mod:
            updated.append({"loc": entry.loc, "lastmod": curr_mod})
    return updated, new_map


@sensor(
    job_name="legal_ingest_job",
    minimum_interval_seconds=3600,
    description="Monitors Cong Bao RSS for new Vietnamese Tax & E-Invoicing documents.",
)
def congbao_rss_sensor(context: SensorEvaluationContext) -> Any:
    cfg = get_settings()
    cursor_data = json.loads(context.cursor) if context.cursor else {"seen_guids": []}
    seen = set(cursor_data.get("seen_guids", []))

    crawler = CongBaoCrawler(user_agent=cfg.crawl_user_agent, rate_limit_sec=cfg.crawl_rate_limit_sec)
    try:
        resp = crawler.client.get(CONGBAO_RSS_URL)
        resp.raise_for_status()
        accepted, updated_seen = filter_new_rss_candidates(resp.text, seen)
    finally:
        crawler.close()

    context.update_cursor(json.dumps({"seen_guids": sorted(updated_seen)[-1000:]}))
    if not accepted:
        return SkipReason("No new Tax & E-Invoicing items found in Cong Bao RSS.")

    return RunRequest(
        run_key=f"congbao-rss-{len(accepted)}-{accepted[0]['guid'][-24:]}",
        run_config={"ops": {"discovered_candidates": {"config": {"urls": [a["url"] for a in accepted]}}}},
    )


@sensor(
    minimum_interval_seconds=21600,
    description="Monitors public vbpl.vn sitemap.xml <lastmod> signals (never calls /api/).",
)
def vbpl_sitemap_sensor(context: SensorEvaluationContext) -> Any:
    cfg = get_settings()
    prev_map = json.loads(context.cursor) if context.cursor else {}
    crawler = CongBaoCrawler(user_agent=cfg.crawl_user_agent, rate_limit_sec=cfg.crawl_rate_limit_sec)
    try:
        resp = crawler.client.get(VBPL_SITEMAP_URL)
        resp.raise_for_status()
        changed, new_map = diff_sitemap_lastmod(resp.text, prev_map)
    finally:
        crawler.close()

    context.update_cursor(json.dumps(new_map))
    if not changed:
        return SkipReason("No updated <lastmod> entries in vbpl.vn sitemap.")
    return SkipReason(f"Detected {len(changed)} updated sitemap entries (signal recorded).")
