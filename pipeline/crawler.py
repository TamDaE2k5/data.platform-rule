"""Responsible Cong Bao & VBPL sitemap crawler with DOCX-first / PDF-fallback downloads."""

from __future__ import annotations

import html as html_mod
import re
import time
import unicodedata
import urllib.parse
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import date, datetime
from email.utils import parsedate_to_datetime
from typing import Callable

import httpx
from bs4 import BeautifulSoup

from pipeline.domain_filter import normalize_doc_number
from pipeline.seed_catalog import CONGBAO_BASE_URL, CONGBAO_SEARCH_API_URL
from pipeline.storage import BronzeStorageProtocol, StoredArtifact

DEFAULT_USER_AGENT = "DAE1411-DataPlatforms-Research/1.0 (+academic-study)"

# Mapping Cong Bao popup__detail--luocdo labels -> (relation_type, direction)
# Note: Cong Bao HTML contains spelling variant "bổ xung" alongside "bổ sung".
LUOCDO_CATEGORY_MAP: tuple[tuple[str, str, str], ...] = (
    ("văn bản căn cứ văn bản này", "BASED_ON", "incoming"),
    ("văn bản sửa đổi bổ sung", "AMENDS", "incoming"),
    ("văn bản sửa đổi bổ xung", "AMENDS", "incoming"),
    ("văn bản thay thế/bãi bỏ/hủy bỏ/đình chỉ một phần", "REPEALS", "incoming"),
    ("văn bản dẫn chiếu", "CITES", "outgoing"),
    ("văn bản bị thay thế/bãi bỏ", "REPLACES", "outgoing"),
    ("văn bản bị sửa đổi bổ sung", "AMENDS", "outgoing"),
    ("văn bản bị sửa đổi bổ xung", "AMENDS", "outgoing"),
    ("văn bản hướng dẫn", "GUIDES", "incoming"),
    ("văn bản thay thế/bãi bỏ/hủy bỏ/đình chỉ", "REPLACES", "incoming"),
    ("văn bản được hướng dẫn", "GUIDES", "outgoing"),
    ("văn bản căn cứ", "BASED_ON", "outgoing"),
)


def assert_robots_compliant(url: str) -> None:
    """Block disallowed paths (specifically vbpl.vn /api/ and /Pages/)."""
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    path = parsed.path or "/"
    if host == "vbpl.vn" or host.endswith(".vbpl.vn"):
        if path.startswith("/api/") or path == "/api" or "/api/" in path:
            raise PermissionError(f"robots.txt forbids vbpl.vn /api/ path: {url}")
        if path.startswith("/Pages/") or path == "/Pages" or "/Pages/" in path:
            raise PermissionError(f"robots.txt forbids vbpl.vn /Pages/ path: {url}")


class RateLimiter:
    """Per-host polite rate limiter (minimum 2.0 seconds between requests)."""

    def __init__(
        self,
        min_interval_sec: float = 2.5,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self.min_interval_sec = max(2.0, float(min_interval_sec))
        self._clock = clock
        self._sleeper = sleeper
        self._last_hit: dict[str, float] = {}

    def wait(self, url: str) -> float:
        host = (urllib.parse.urlparse(url).hostname or "default").lower()
        now = self._clock()
        last = self._last_hit.get(host)
        waited = 0.0
        if last is not None:
            elapsed = now - last
            if elapsed < self.min_interval_sec:
                waited = self.min_interval_sec - elapsed
                self._sleeper(waited)
        self._last_hit[host] = self._clock()
        return waited


@dataclass(frozen=True)
class RSSItem:
    title: str
    link: str
    guid: str
    pub_date: datetime | None
    congbao_id: str | None
    description: str


@dataclass(frozen=True)
class ListEntry:
    url: str
    congbao_id: str | None
    title: str
    summary: str = ""


@dataclass(frozen=True)
class ListPageResult:
    entries: list[ListEntry]
    current_page: int
    total_pages: int


@dataclass(frozen=True)
class LuocDoEdge:
    relation_type: str
    direction: str  # "outgoing" (this doc -> other) or "incoming" (other -> this doc)
    target_title: str
    target_url: str | None
    target_doc_number: str | None


@dataclass
class CongBaoDetailMeta:
    page_url: str
    congbao_id: str | None
    doc_type: str = ""
    doc_number: str = ""
    issuing_body: str = ""
    issued_date: date | None = None
    effective_date: date | None = None
    title: str = ""
    signer: str = ""
    gazette_number: str = ""
    docx_url: str | None = None
    pdf_stream_url: str | None = None
    cdn_pdf_url: str | None = None
    luocdo_edges: list[LuocDoEdge] = field(default_factory=list)


@dataclass(frozen=True)
class SitemapEntry:
    loc: str
    lastmod: str | None


@dataclass(frozen=True)
class DownloadedArtifact:
    file_format: str
    source_url: str
    http_status: int
    stored: StoredArtifact
    fallback_used: bool


def extract_congbao_id(url: str) -> str | None:
    match = re.search(r"-(\d+)\.htm(?:$|\?)", url)
    return match.group(1) if match else None


def parse_vn_date(raw: str) -> date | None:
    if not raw:
        return None
    text = unicodedata.normalize("NFC", raw).strip()
    m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", text)
    if m:
        day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return date(year, month, day)
        except ValueError:
            return None
    m2 = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", text)
    if m2:
        try:
            return date(int(m2.group(1)), int(m2.group(2)), int(m2.group(3)))
        except ValueError:
            return None
    return None


def _extract_doc_number_from_text(text: str) -> str | None:
    m = re.search(r"\b(\d{1,4}/\d{4}/[A-ZĐa-zđ0-9]+(?:-[A-ZĐa-zđ0-9]+)*)\b", text)
    return normalize_doc_number(m.group(1)) if m else None


def _clean_text(raw: str) -> str:
    return re.sub(r"\s+", " ", html_mod.unescape(raw or "")).strip()


def parse_congbao_rss(xml_text: str) -> list[RSSItem]:
    """Parse Cong Bao RSS feed; falls back to <description> when <title> is empty."""
    cleaned = xml_text.lstrip("\ufeff").strip()
    root = ET.fromstring(cleaned)
    items: list[RSSItem] = []
    for elem in root.findall(".//channel/item"):
        raw_title = _clean_text(elem.findtext("title") or "")
        raw_desc = _clean_text(elem.findtext("description") or "")
        # Strip HTML tags inside CDATA description if any
        if "<" in raw_desc:
            raw_desc = _clean_text(BeautifulSoup(raw_desc, "lxml").get_text(" "))
        title = raw_title if raw_title else raw_desc
        link = _clean_text(elem.findtext("link") or "")
        guid = _clean_text(elem.findtext("guid") or link)
        pub_raw = _clean_text(elem.findtext("pubDate") or "")
        pub_dt: datetime | None = None
        if pub_raw:
            try:
                pub_dt = parsedate_to_datetime(pub_raw)
            except (TypeError, ValueError):
                pub_dt = None
        if not link:
            continue
        items.append(
            RSSItem(
                title=title,
                link=link,
                guid=guid,
                pub_date=pub_dt,
                congbao_id=extract_congbao_id(link),
                description=raw_desc,
            )
        )
    return items


def parse_congbao_list_page(
    html_text: str,
    base_url: str = CONGBAO_BASE_URL,
) -> ListPageResult:
    """Parse a Cong Bao issuer/type listing page for document URLs and pagination count."""
    soup = BeautifulSoup(html_text, "lxml")
    seen: set[str] = set()
    entries: list[ListEntry] = []
    for anchor in soup.find_all("a", href=True):
        href = anchor["href"].strip()
        if "/van-ban/" not in href or not href.endswith(".htm"):
            continue
        full_url = urllib.parse.urljoin(base_url, href)
        if full_url in seen:
            continue
        seen.add(full_url)
        title = _clean_text(anchor.get("title") or anchor.get_text(" "))
        entries.append(
            ListEntry(
                url=full_url,
                congbao_id=extract_congbao_id(full_url),
                title=title,
            )
        )

    m_total = re.search(r"totalPageSodo\s*=\s*(\d+)", html_text)
    m_curr = re.search(r"pageIndexSodo\s*=\s*(\d+)", html_text)
    return ListPageResult(
        entries=entries,
        current_page=int(m_curr.group(1)) if m_curr else 1,
        total_pages=int(m_total.group(1)) if m_total else 1,
    )


def _map_luocdo_category(label: str) -> tuple[str, str] | None:
    folded = _clean_text(label).lower()
    for prefix, rel_type, direction in LUOCDO_CATEGORY_MAP:
        if folded.startswith(prefix):
            return rel_type, direction
    return None


def parse_congbao_detail_html(html_text: str, page_url: str) -> CongBaoDetailMeta:
    """Parse Cong Bao detail page metadata (thuoctinh), graph (luocdo), and download links."""
    soup = BeautifulSoup(html_text, "lxml")
    meta = CongBaoDetailMeta(
        page_url=page_url,
        congbao_id=extract_congbao_id(page_url),
    )

    # 1. Attributes panel: popup__detail--thuoctinh
    attr_box = soup.select_one(".popup__detail--thuoctinh")
    if attr_box:
        for row in attr_box.select(".row"):
            name_el = row.select_one(".name")
            val_el = row.select_one(".value")
            if not name_el or not val_el:
                continue
            key = _clean_text(name_el.get_text(" ")).lower()
            val = _clean_text(val_el.get_text(" "))
            if "loại văn bản" in key:
                meta.doc_type = val
            elif "số, ký hiệu" in key or "số ký hiệu" in key:
                meta.doc_number = normalize_doc_number(val)
            elif "cơ quan ban hành" in key:
                meta.issuing_body = val
            elif "ngày ban hành" in key:
                meta.issued_date = parse_vn_date(val)
            elif "ngày hiệu lực" in key:
                meta.effective_date = parse_vn_date(val)
            elif "trích yếu" in key:
                meta.title = val
            elif "người ký" in key:
                meta.signer = val
            elif "công báo" in key:
                meta.gazette_number = val

    if not meta.title and soup.title:
        meta.title = _clean_text(soup.title.get_text(" "))
    if not meta.doc_number:
        meta.doc_number = _extract_doc_number_from_text(meta.title) or ""

    # 2. Relationship graph panel: popup__detail--luocdo
    luocdo_box = soup.select_one(".popup__detail--luocdo")
    if luocdo_box:
        for item in luocdo_box.select(".item--forr"):
            label_el = item.select_one(".text-l")
            if not label_el:
                continue
            raw_label = re.sub(r"\[\d+\]", "", label_el.get_text(" "))
            mapped = _map_luocdo_category(raw_label)
            if not mapped:
                continue
            rel_type, direction = mapped
            for anchor in item.select(".box--child-for a[href]"):
                href = anchor["href"].strip()
                t_url = urllib.parse.urljoin(CONGBAO_BASE_URL, href) if href != "#" else None
                t_title = _clean_text(anchor.get_text(" "))
                meta.luocdo_edges.append(
                    LuocDoEdge(
                        relation_type=rel_type,
                        direction=direction,
                        target_title=t_title,
                        target_url=t_url,
                        target_doc_number=_extract_doc_number_from_text(t_title),
                    )
                )

    # 3. File download URLs (DOCX stream, PDF stream, direct signed CDN PDF)
    for anchor in soup.find_all("a", href=True):
        href = html_mod.unescape(anchor["href"].strip())
        low = href.lower()
        if "file_name=" in low and low.endswith(".docx") and not meta.docx_url:
            meta.docx_url = href
        elif "file_name=" in low and low.endswith(".pdf") and not meta.pdf_stream_url:
            meta.pdf_stream_url = href
        elif "congbaocdn.chinhphu.vn" in low and low.endswith(".pdf") and not meta.cdn_pdf_url:
            meta.cdn_pdf_url = href

    return meta


def parse_vbpl_sitemap(xml_text: str) -> list[SitemapEntry]:
    """Parse vbpl.vn public sitemap.xml (<loc> and <lastmod> only)."""
    cleaned = xml_text.lstrip("\ufeff").strip()
    root = ET.fromstring(cleaned)
    entries: list[SitemapEntry] = []
    for node in root:
        tag_name = node.tag.rsplit("}", 1)[-1].lower()
        if tag_name not in {"url", "sitemap"}:
            continue
        loc = None
        lastmod = None
        for child in node:
            ctag = child.tag.rsplit("}", 1)[-1].lower()
            if ctag == "loc" and child.text:
                loc = child.text.strip()
            elif ctag == "lastmod" and child.text:
                lastmod = child.text.strip()
        if loc:
            assert_robots_compliant(loc)
            entries.append(SitemapEntry(loc=loc, lastmod=lastmod))
    return entries


def _is_valid_docx(data: bytes) -> bool:
    return len(data) > 4 and data[:2] == b"PK"


def _is_valid_pdf(data: bytes) -> bool:
    return len(data) > 4 and data[:4] == b"%PDF"


class CongBaoCrawler:
    """Polite HTTP crawler with automatic DOCX -> signed CDN PDF fallback."""

    def __init__(
        self,
        user_agent: str = DEFAULT_USER_AGENT,
        rate_limit_sec: float = 2.5,
        timeout_sec: float = 30.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.rate_limiter = RateLimiter(min_interval_sec=rate_limit_sec)
        self._owns_client = client is None
        self.client = client or httpx.Client(
            headers={
                "User-Agent": user_agent,
                "Referer": f"{CONGBAO_BASE_URL}/",
                "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
            },
            timeout=timeout_sec,
            follow_redirects=True,
        )

    def close(self) -> None:
        if self._owns_client:
            self.client.close()

    def _get(self, url: str) -> httpx.Response:
        assert_robots_compliant(url)
        self.rate_limiter.wait(url)
        return self.client.get(url)

    def fetch_rss(self, rss_url: str) -> list[RSSItem]:
        resp = self._get(rss_url)
        resp.raise_for_status()
        return parse_congbao_rss(resp.text)

    def fetch_list_page(self, list_url: str) -> ListPageResult:
        resp = self._get(list_url)
        resp.raise_for_status()
        return parse_congbao_list_page(resp.text)

    def fetch_detail_meta(self, detail_url: str) -> tuple[CongBaoDetailMeta, bytes]:
        resp = self._get(detail_url)
        resp.raise_for_status()
        return parse_congbao_detail_html(resp.text, detail_url), resp.content

    def fetch_vbpl_sitemap(self, sitemap_url: str) -> list[SitemapEntry]:
        assert_robots_compliant(sitemap_url)
        resp = self._get(sitemap_url)
        resp.raise_for_status()
        return parse_vbpl_sitemap(resp.text)

    def search_documents(
        self,
        query: str,
        page: int = 1,
        page_size: int = 20,
    ) -> list[CongBaoDetailMeta]:
        """Query the official public Cong Bao JSON search API (api-searchcongbao.chinhphu.vn)."""
        url = CONGBAO_SEARCH_API_URL
        assert_robots_compliant(url)
        self.rate_limiter.wait(url)
        payload = {
            "filters": {"filters_mode": "or"},
            "page": page,
            "page_size": page_size,
            "query": query,
        }
        headers = {
            "Content-Type": "application/json",
            "Origin": CONGBAO_BASE_URL,
            "Referer": f"{CONGBAO_BASE_URL}/tim-kiem-van-ban.htm",
        }
        last_exc: Exception | None = None
        for attempt in range(2):
            try:
                resp = self.client.post(url, json=payload, headers=headers)
                resp.raise_for_status()
                data = resp.json()
                break
            except Exception as exc:
                last_exc = exc
                if attempt == 0:
                    time.sleep(2.5)
                    continue
                raise last_exc

        results: list[CongBaoDetailMeta] = []
        for item in data.get("data") or []:
            doc_id = str(item.get("id_van_ban") or "") or None
            so_ky_hieu = normalize_doc_number(str(item.get("so_ky_hieu") or ""))
            issuers = item.get("ten_co_quan") or []
            if isinstance(issuers, list):
                issuing_body = ", ".join(str(x).strip() for x in issuers if x)
            else:
                issuing_body = str(issuers).strip()
            signers = item.get("nguoi_ky") or []
            if isinstance(signers, list):
                signer = ", ".join(str(x).strip() for x in signers if x)
            else:
                signer = str(signers).strip()

            files = sorted(
                item.get("danh_sach_tep_van_ban") or [],
                key=lambda f: int(f.get("thu_tu") or 999),
            )
            docx_url = None
            cdn_pdf_url = None
            for f in files:
                ext = str(f.get("file_extension") or "").lower().lstrip(".")
                path = str(f.get("duong_dan") or "").strip()
                if not path:
                    continue
                if ext == "docx" and docx_url is None:
                    docx_url = path
                elif ext == "pdf" and cdn_pdf_url is None:
                    cdn_pdf_url = path

            page_url = (
                f"{CONGBAO_BASE_URL}/van-ban/van-ban-{doc_id}.htm"
                if doc_id
                else CONGBAO_BASE_URL
            )
            results.append(
                CongBaoDetailMeta(
                    page_url=page_url,
                    congbao_id=doc_id,
                    doc_type=str(item.get("loai_van_ban") or "").strip(),
                    doc_number=so_ky_hieu,
                    issuing_body=issuing_body,
                    issued_date=parse_vn_date(str(item.get("ngay_ban_hanh") or "")),
                    effective_date=parse_vn_date(str(item.get("ngay_co_hieu_luc") or "")),
                    title=str(item.get("trich_yeu") or item.get("tieu_de") or "").strip(),
                    signer=signer,
                    gazette_number=str(item.get("danh_sach_dang_trong_cong_bao") or "").strip(),
                    docx_url=docx_url,
                    cdn_pdf_url=cdn_pdf_url,
                )
            )
        return results

    def download_document_artifact(
        self,
        meta: CongBaoDetailMeta,
        storage: BronzeStorageProtocol,
    ) -> DownloadedArtifact | None:
        """Try DOCX stream first; automatically fall back to direct signed CDN PDF on failure."""
        doc_key_prefix = f"congbao/{meta.congbao_id or 'unknown'}"
        candidates: list[tuple[str, str, str, bool]] = []
        if meta.docx_url:
            candidates.append(
                (
                    meta.docx_url,
                    "docx",
                    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    False,
                )
            )
        if meta.cdn_pdf_url:
            candidates.append((meta.cdn_pdf_url, "pdf", "application/pdf", bool(meta.docx_url)))
        if meta.pdf_stream_url and meta.pdf_stream_url != meta.cdn_pdf_url:
            candidates.append((meta.pdf_stream_url, "pdf", "application/pdf", True))

        for url, fmt, ctype, is_fallback in candidates:
            try:
                resp = self._get(url)
            except httpx.HTTPError:
                continue
            if resp.status_code != 200:
                continue
            data = resp.content
            if fmt == "docx" and not _is_valid_docx(data):
                continue
            if fmt == "pdf" and not _is_valid_pdf(data):
                continue
            key = f"{doc_key_prefix}/document.{fmt}"
            stored = storage.put_bytes(key=key, data=data, content_type=ctype)
            return DownloadedArtifact(
                file_format=fmt,
                source_url=url,
                http_status=resp.status_code,
                stored=stored,
                fallback_used=is_fallback,
            )
        return None
