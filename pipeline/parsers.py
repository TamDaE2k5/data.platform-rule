"""Vietnamese legal document parser: cleaning, hierarchy, effective dates, amendments, pyvi."""

from __future__ import annotations

import hashlib
import io
import re
import shutil
import subprocess
import tempfile
import unicodedata
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from docx import Document as DocxDocument
from pypdf import PdfReader

from pipeline.domain_filter import normalize_doc_number

# Structure regexes (match normalized NFC lines; MULTILINE enabled for full-document scans)
RE_CHAPTER = re.compile(r"^Chương\s+([IVXLCDM]+|\d+)\b[\.\:\-]?\s*(.*)$", re.IGNORECASE | re.MULTILINE)
RE_SECTION = re.compile(r"^Mục\s+(\d+|[IVXLCDM]+)\b[\.\:\-]?\s*(.*)$", re.IGNORECASE | re.MULTILINE)
RE_ARTICLE = re.compile(r"^Điều\s+(\d+[a-z]?)\s*[\.\:\-]\s*(.*)$", re.IGNORECASE | re.MULTILINE)
RE_CLAUSE = re.compile(r"^(\d+[a-z]?)\.\s+(.+)$")
RE_POINT = re.compile(r"^([a-zđ])\)\s+(.+)$")

# Cleaning regexes for Cong Bao PDF/DOCX noise
RE_SIG_LINE = re.compile(
    r"^(?:Ký\s+bởi\s*:\s*CÔNG\s+BÁO|Cơ\s+quan\s*:\s*VĂN\s+PHÒNG\s+CHÍNH\s+PHỦ|"
    r"Ngày\s+ký\s*:\s*\d{4}-\d{2}-\d{2}|CÔNG\s+BÁO\s*/\s*Số\s+).*$",
    re.IGNORECASE,
)

# Effective date regexes
_VN_DATE_LONG = r"(?:ngày\s+)?(\d{1,2})\s+tháng\s+(\d{1,2})\s+năm\s+(\d{4})"
_VN_DATE_SLASH = r"(\d{1,2})/(\d{1,2})/(\d{4})"
_VN_DATE_ANY = rf"(?:{_VN_DATE_LONG}|{_VN_DATE_SLASH})"

RE_EFF_RANGE = re.compile(
    rf"(?:áp\s+dụng|có\s+hiệu\s+lực(?:\s+thi\s+hành)?)\s*(?:kể\s+)?từ\s+ngày\s*{_VN_DATE_ANY}"
    rf"\s+đến\s+(?:hết\s+)?ngày\s*{_VN_DATE_ANY}",
    re.IGNORECASE,
)
RE_EFF_START = re.compile(
    rf"có\s+hiệu\s+lực(?:\s+thi\s+hành)?\s*(?:kể\s+)?từ\s+ngày\s*{_VN_DATE_ANY}",
    re.IGNORECASE,
)
RE_EFF_RELATIVE = re.compile(
    r"có\s+hiệu\s+lực(?:\s+thi\s+hành)?\s+sau\s+(\d{1,3})\s+ngày\s+kể\s+từ\s+ngày\s+(?:ký|ban\s+hành)",
    re.IGNORECASE,
)
RE_EFF_IMMEDIATE = re.compile(
    r"có\s+hiệu\s+lực(?:\s+thi\s+hành)?\s+(?:kể\s+)?từ\s+ngày\s+(?:ký|ban\s+hành)",
    re.IGNORECASE,
)
RE_EXPIRY_END = re.compile(
    rf"đến\s+(?:hết\s+)?ngày\s*{_VN_DATE_ANY}",
    re.IGNORECASE,
)

# Doc number pattern (Vietnamese legal numbering)
DOC_NUM_PAT = r"(\d{1,4}/\d{4}/[A-ZĐa-zđ0-9]+(?:-[A-ZĐa-zđ0-9]+)*)"
UNIT_TARGET_PAT = (
    r"(?:(điểm\s+[a-zđ])\s+)?"
    r"(?:(khoản\s+\d+[a-z]?)\s+)?"
    r"(?:(Điều\s+\d+[a-z]?)\s+)?"
)

RE_ACTION_AMEND = re.compile(
    rf"(?:sửa\s+đổi,\s*bổ\s+sung|sửa\s+đổi|bổ\s+sung)\s+{UNIT_TARGET_PAT}"
    rf"(?:của\s+)?(?:Luật|Nghị\s+định|Thông\s+tư|Nghị\s+quyết|Quyết\s+định)[^.;\n]{{0,60}}?số\s+{DOC_NUM_PAT}",
    re.IGNORECASE,
)
RE_ACTION_REPEAL = re.compile(
    rf"bãi\s+bỏ\s+{UNIT_TARGET_PAT}"
    rf"(?:của\s+)?(?:Luật|Nghị\s+định|Thông\s+tư|Nghị\s+quyết|Quyết\s+định)[^.;\n]{{0,60}}?số\s+{DOC_NUM_PAT}",
    re.IGNORECASE,
)
RE_ACTION_REPLACE = re.compile(
    rf"thay\s+thế\s+(?:Luật|Nghị\s+định|Thông\s+tư|Nghị\s+quyết|Quyết\s+định)[^.;\n]{{0,60}}?số\s+{DOC_NUM_PAT}",
    re.IGNORECASE,
)
RE_ACTION_GUIDE = re.compile(
    rf"(?:hướng\s+dẫn(?:\s+thi\s+hành|\s+thực\s+hiện)?|quy\s+định\s+chi\s+tiết)"
    rf"[^.;\n]{{0,80}}?(?:Luật|Nghị\s+định|Nghị\s+quyết)[^.;\n]{{0,60}}?số\s+{DOC_NUM_PAT}",
    re.IGNORECASE,
)
RE_BASED_ON = re.compile(
    rf"Căn\s+cứ\s+[^;\n]{{0,120}}?số\s+{DOC_NUM_PAT}",
    re.IGNORECASE,
)

# Lazy optional import for pyvi
_PYVI_TOKENIZER: Any = None
_PYVI_TRIED = False


def segment_vietnamese(text: str, max_chunk_chars: int = 2000) -> str:
    """Word-segment Vietnamese text using pyvi for improved BM25 / simple tsvector matching."""
    global _PYVI_TOKENIZER, _PYVI_TRIED
    normalized = unicodedata.normalize("NFC", text or "").strip()
    if not normalized:
        return ""
    if not _PYVI_TRIED:
        _PYVI_TRIED = True
        try:
            from pyvi import ViTokenizer  # type: ignore[import-untyped]

            _PYVI_TOKENIZER = ViTokenizer
        except Exception:
            _PYVI_TOKENIZER = None
    if _PYVI_TOKENIZER is None:
        return normalized

    if len(normalized) <= max_chunk_chars:
        try:
            return _PYVI_TOKENIZER.tokenize(normalized)
        except Exception:
            return normalized

    parts: list[str] = []
    for i in range(0, len(normalized), max_chunk_chars):
        chunk = normalized[i : i + max_chunk_chars]
        try:
            parts.append(_PYVI_TOKENIZER.tokenize(chunk))
        except Exception:
            parts.append(chunk)
    return " ".join(parts)


@dataclass(frozen=True)
class EffectiveDateResult:
    valid_from: date | None
    valid_to: date | None  # half-open exclusive upper bound; None means unbounded
    source: str
    evidence: str = ""


@dataclass
class ParsedUnit:
    unit_code: str
    parent_code: str | None
    unit_type: str  # chapter | section | article | clause | point
    unit_label: str
    hierarchy_path: str
    depth: int
    ordinal: int
    content_text: str
    content_segmented: str = ""
    context_json: dict[str, Any] = field(default_factory=dict)

    @property
    def content_sha256(self) -> str:
        return hashlib.sha256(self.content_text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ParsedCitation:
    source_doc_number: str
    target_doc_number: str
    relation_type: str
    target_unit_code: str | None = None
    evidence_text: str = ""
    source_origin: str = "body_regex"


@dataclass(frozen=True)
class ParsedAmendment:
    amending_doc_number: str
    target_doc_number: str
    target_unit_code: str | None
    action_type: str  # AMEND | REPEAL | REPLACE | EXTEND
    effective_date: date | None
    evidence_text: str = ""


@dataclass
class ParsedDocument:
    doc_number: str
    doc_type: str
    title: str
    issuing_body: str
    signer: str
    issued_date: date | None
    effective_date: date | None
    expiry_date: date | None
    effective_date_source: str
    gazette_number: str
    source_url: str
    cleaned_text: str
    units: list[ParsedUnit] = field(default_factory=list)
    citations: list[ParsedCitation] = field(default_factory=list)
    amendments: list[ParsedAmendment] = field(default_factory=list)
    metadata_json: dict[str, Any] = field(default_factory=dict)


def extract_text_from_docx(data: bytes) -> str:
    """Extract ordered paragraphs and table cell text from a DOCX buffer (with raw XML fallback)."""
    try:
        doc = DocxDocument(io.BytesIO(data))
        lines: list[str] = []
        from docx.oxml.text.paragraph import CT_P
        from docx.oxml.table import CT_Tbl
        from docx.table import Table
        from docx.text.paragraph import Paragraph

        for child in doc.element.body.iterchildren():
            if isinstance(child, CT_P):
                txt = Paragraph(child, doc).text.strip()
                if txt:
                    lines.append(txt)
            elif isinstance(child, CT_Tbl):
                tbl = Table(child, doc)
                for row in tbl.rows:
                    cells = [re.sub(r"\s+", " ", c.text).strip() for c in row.cells]
                    row_txt = " | ".join(c for c in cells if c)
                    if row_txt:
                        lines.append(row_txt)
        return "\n".join(lines)
    except Exception:
        import xml.etree.ElementTree as ET
        import zipfile

        with zipfile.ZipFile(io.BytesIO(data)) as zf:
            xml_bytes = zf.read("word/document.xml")
        root = ET.fromstring(xml_bytes)
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        paras = [
            "".join(t.text or "" for t in p.findall(".//w:t", ns)).strip()
            for p in root.findall(".//w:p", ns)
        ]
        return "\n".join(p for p in paras if p)


def extract_text_from_pdf(data: bytes) -> str:
    """Extract Vietnamese text using pdftotext (preferred) with pypdf fallback."""
    if shutil.which("pdftotext"):
        with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as tmp:
            tmp.write(data)
            tmp_path = Path(tmp.name)
        try:
            proc = subprocess.run(
                ["pdftotext", "-enc", "UTF-8", str(tmp_path), "-"],
                check=False,
                capture_output=True,
                text=True,
                timeout=60,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return proc.stdout
        finally:
            tmp_path.unlink(missing_ok=True)

    reader = PdfReader(io.BytesIO(data))
    return "\n".join((page.extract_text() or "") for page in reader.pages)


def _is_structural_start(line: str) -> bool:
    return bool(
        RE_CHAPTER.match(line)
        or RE_SECTION.match(line)
        or RE_ARTICLE.match(line)
        or RE_CLAUSE.match(line)
        or RE_POINT.match(line)
        or line.startswith("Căn cứ ")
    )


def clean_congbao_text(raw_text: str) -> str:
    """Normalize NFC, strip Cong Bao signature blocks & page headers, unwrap soft line breaks."""
    normalized = unicodedata.normalize("NFC", raw_text or "")
    normalized = normalized.replace("\r\n", "\n").replace("\r", "\n").replace("\x0c", "\n")

    filtered: list[str] = []
    for raw_line in normalized.split("\n"):
        line = re.sub(r"[ \t]+", " ", raw_line).strip()
        if not line:
            filtered.append("")
            continue
        if RE_SIG_LINE.match(line):
            continue
        # Drop isolated page numbers produced by pdftotext
        if re.fullmatch(r"\d{1,4}", line):
            continue
        filtered.append(line)

    # Collapse soft-wrapped lines inside paragraphs while preserving structural starts
    paragraphs: list[str] = []
    buf = ""
    for line in filtered:
        if not line:
            if buf:
                paragraphs.append(buf)
                buf = ""
            continue
        if not buf:
            buf = line
        elif _is_structural_start(line):
            paragraphs.append(buf)
            buf = line
        elif buf.endswith((".", ":", ";", "!", "?")):
            paragraphs.append(buf)
            buf = line
        else:
            buf = f"{buf} {line}"
    if buf:
        paragraphs.append(buf)
    return "\n".join(paragraphs)


def _parse_date_tuple(groups: tuple[str | None, ...], offset: int = 0) -> date | None:
    """Parse date from either (d, m, y, None, None, None) or (None, None, None, d, m, y)."""
    d1, m1, y1, d2, m2, y2 = groups[offset : offset + 6]
    day_s, mon_s, yr_s = (d1, m1, y1) if d1 else (d2, m2, y2)
    if not (day_s and mon_s and yr_s):
        return None
    try:
        return date(int(yr_s), int(mon_s), int(day_s))
    except ValueError:
        return None


def _extract_effective_section(cleaned_text: str) -> str:
    """Focus date extraction on 'Hiệu lực thi hành' article(s) to avoid preamble confusion."""
    matches = list(RE_ARTICLE.finditer(cleaned_text))
    if not matches:
        return cleaned_text[-2500:]
    # Prefer articles explicitly mentioning "Hiệu lực"
    eff_chunks: list[str] = []
    for idx, match in enumerate(matches):
        start = match.start()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(cleaned_text)
        chunk = cleaned_text[start:end]
        if re.search(r"hiệu\s+lực(?:\s+thi\s+hành)?", chunk[:250], re.IGNORECASE):
            eff_chunks.append(chunk)
    if eff_chunks:
        return "\n".join(eff_chunks)
    # Fallback to last 2 articles
    return cleaned_text[matches[max(0, len(matches) - 2)].start() :]


def extract_effective_dates(
    cleaned_text: str,
    metadata_effective_date: date | None = None,
    issued_date: date | None = None,
    doc_type: str = "",
) -> EffectiveDateResult:
    """Extract half-open effective period [valid_from, valid_to) with strict source tracking."""
    eff_section = _extract_effective_section(cleaned_text)

    # Always inspect for explicit expiry boundary ("đến hết ngày ...") only if strictly after start
    detected_expiry: date | None = None
    m_range = RE_EFF_RANGE.search(eff_section)
    if m_range:
        range_start = _parse_date_tuple(m_range.groups(), 0)
        range_end_inclusive = _parse_date_tuple(m_range.groups(), 6)
        if range_end_inclusive:
            cand_exp = range_end_inclusive + timedelta(days=1)
            if range_start is None or cand_exp > range_start:
                detected_expiry = cand_exp
        if range_start and (metadata_effective_date is None):
            return EffectiveDateResult(
                valid_from=range_start,
                valid_to=detected_expiry,
                source="body_range",
                evidence=m_range.group(0),
            )
    else:
        m_exp = RE_EXPIRY_END.search(eff_section)
        if m_exp:
            exp_incl = _parse_date_tuple(m_exp.groups(), 0)
            if exp_incl:
                detected_expiry = exp_incl + timedelta(days=1)

    if metadata_effective_date is not None:
        safe_exp = detected_expiry if (detected_expiry and detected_expiry > metadata_effective_date) else None
        return EffectiveDateResult(
            valid_from=metadata_effective_date,
            valid_to=safe_exp,
            source="metadata",
            evidence="thuoctinh.effective_date",
        )

    is_vbhn = "hợp nhất" in (doc_type or "").lower() or "VĂN BẢN HỢP NHẤT" in cleaned_text[:500].upper()
    has_eff_article = bool(
        re.search(r"^Điều\s+\d+[a-z]?\s*[\.\:\-][^\n]{0,120}hiệu\s+lực", cleaned_text, re.IGNORECASE | re.MULTILINE)
    )
    if is_vbhn and not has_eff_article:
        preamble = cleaned_text[:2000]
        m_pre = RE_EFF_START.search(preamble)
        if m_pre:
            dt = _parse_date_tuple(m_pre.groups(), 0)
            if dt:
                return EffectiveDateResult(
                    valid_from=dt,
                    valid_to=detected_expiry,
                    source="vbhn_preamble",
                    evidence=m_pre.group(0),
                )

    m_start = RE_EFF_START.search(eff_section)
    if m_start:
        dt = _parse_date_tuple(m_start.groups(), 0)
        if dt:
            safe_exp = detected_expiry if (detected_expiry and detected_expiry > dt) else None
            return EffectiveDateResult(
                valid_from=dt,
                valid_to=safe_exp,
                source="body_explicit",
                evidence=m_start.group(0),
            )

    m_rel = RE_EFF_RELATIVE.search(eff_section)
    if m_rel and issued_date is not None:
        days = int(m_rel.group(1))
        return EffectiveDateResult(
            valid_from=issued_date + timedelta(days=days),
            valid_to=detected_expiry,
            source="body_relative",
            evidence=m_rel.group(0),
        )

    m_imm = RE_EFF_IMMEDIATE.search(eff_section)
    if m_imm and issued_date is not None:
        return EffectiveDateResult(
            valid_from=issued_date,
            valid_to=detected_expiry,
            source="body_immediate",
            evidence=m_imm.group(0),
        )

    # VBHN preamble carries original effective date before "Căn cứ"
    if "hợp nhất" in (doc_type or "").lower() or "VĂN BẢN HỢP NHẤT" in cleaned_text[:500].upper():
        preamble = cleaned_text[:2000]
        m_pre = RE_EFF_START.search(preamble)
        if m_pre:
            dt = _parse_date_tuple(m_pre.groups(), 0)
            if dt:
                return EffectiveDateResult(
                    valid_from=dt,
                    valid_to=detected_expiry,
                    source="vbhn_preamble",
                    evidence=m_pre.group(0),
                )

    if issued_date is not None:
        return EffectiveDateResult(
            valid_from=issued_date,
            valid_to=detected_expiry,
            source="fallback_issued",
            evidence="fallback to issued_date",
        )

    return EffectiveDateResult(valid_from=None, valid_to=detected_expiry, source="missing")


def _slug(val: str) -> str:
    nfkd = unicodedata.normalize("NFKD", val.replace("đ", "d").replace("Đ", "D"))
    ascii_s = "".join(ch for ch in nfkd if not unicodedata.combining(ch)).lower()
    return re.sub(r"[^a-z0-9]+", "_", ascii_s).strip("_")


def parse_legal_hierarchy(
    cleaned_text: str,
    doc_meta: dict[str, Any] | None = None,
    apply_segmentation: bool = True,
) -> list[ParsedUnit]:
    """Parse Chapter -> Section -> Article -> Clause -> Point tree from normalized Vietnamese text."""
    doc_meta = doc_meta or {}
    doc_number = doc_meta.get("doc_number", "")
    doc_title = doc_meta.get("title", "")

    units: list[ParsedUnit] = []
    ordinal = 0

    current_chapter: ParsedUnit | None = None
    current_section: ParsedUnit | None = None
    current_article: ParsedUnit | None = None
    current_clause: ParsedUnit | None = None
    current_active: ParsedUnit | None = None

    def _make_context(label: str, path: str) -> dict[str, Any]:
        return {
            "doc_number": doc_number,
            "doc_title": doc_title,
            "chapter": current_chapter.unit_label if current_chapter else None,
            "section": current_section.unit_label if current_section else None,
            "article": current_article.unit_label if current_article else None,
            "clause": current_clause.unit_label if current_clause else None,
            "hierarchy_path": path,
            "unit_label": label,
        }

    def _append_unique(unit: ParsedUnit) -> ParsedUnit:
        # Ensure doc-scoped unit_code uniqueness if text repeats a number (e.g. appendices)
        existing = {u.unit_code for u in units}
        if unit.unit_code in existing:
            suffix = 2
            while f"{unit.unit_code}_v{suffix}" in existing:
                suffix += 1
            unit.unit_code = f"{unit.unit_code}_v{suffix}"
        units.append(unit)
        return unit

    for line in cleaned_text.split("\n"):
        s = line.strip()
        if not s:
            continue

        m_chap = RE_CHAPTER.match(s)
        if m_chap:
            ordinal += 1
            num, rest = m_chap.group(1).upper(), m_chap.group(2).strip()
            label = f"Chương {num}" + (f": {rest}" if rest else "")
            code = f"chuong_{_slug(num)}"
            path = f"Chương {num}"
            current_chapter = _append_unique(
                ParsedUnit(
                    unit_code=code,
                    parent_code=None,
                    unit_type="chapter",
                    unit_label=label,
                    hierarchy_path=path,
                    depth=0,
                    ordinal=ordinal,
                    content_text=s,
                    context_json=_make_context(label, path),
                )
            )
            current_section = None
            current_article = None
            current_clause = None
            current_active = current_chapter
            continue

        m_sec = RE_SECTION.match(s)
        if m_sec:
            ordinal += 1
            num, rest = m_sec.group(1).upper(), m_sec.group(2).strip()
            label = f"Mục {num}" + (f": {rest}" if rest else "")
            parent = current_chapter
            code_prefix = f"{parent.unit_code}_" if parent else ""
            code = f"{code_prefix}muc_{_slug(num)}"
            path = f"{parent.hierarchy_path} > Mục {num}" if parent else f"Mục {num}"
            current_section = _append_unique(
                ParsedUnit(
                    unit_code=code,
                    parent_code=parent.unit_code if parent else None,
                    unit_type="section",
                    unit_label=label,
                    hierarchy_path=path,
                    depth=1 if parent else 0,
                    ordinal=ordinal,
                    content_text=s,
                    context_json=_make_context(label, path),
                )
            )
            current_article = None
            current_clause = None
            current_active = current_section
            continue

        m_art = RE_ARTICLE.match(s)
        if m_art:
            ordinal += 1
            num, rest = m_art.group(1).lower(), m_art.group(2).strip()
            label = f"Điều {num}" + (f". {rest}" if rest else "")
            parent = current_section or current_chapter
            code = f"dieu_{_slug(num)}"
            path = f"{parent.hierarchy_path} > Điều {num}" if parent else f"Điều {num}"
            depth = (parent.depth + 1) if parent else 0
            current_article = _append_unique(
                ParsedUnit(
                    unit_code=code,
                    parent_code=parent.unit_code if parent else None,
                    unit_type="article",
                    unit_label=label,
                    hierarchy_path=path,
                    depth=depth,
                    ordinal=ordinal,
                    content_text=s,
                    context_json=_make_context(label, path),
                )
            )
            current_clause = None
            current_active = current_article
            continue

        m_clause = RE_CLAUSE.match(s)
        if m_clause and current_article is not None:
            ordinal += 1
            num = m_clause.group(1).lower()
            label = f"Khoản {num}"
            code = f"{current_article.unit_code}_khoan_{_slug(num)}"
            path = f"{current_article.hierarchy_path} > Khoản {num}"
            current_clause = _append_unique(
                ParsedUnit(
                    unit_code=code,
                    parent_code=current_article.unit_code,
                    unit_type="clause",
                    unit_label=label,
                    hierarchy_path=path,
                    depth=min(current_article.depth + 1, 5),
                    ordinal=ordinal,
                    content_text=s,
                    context_json=_make_context(label, path),
                )
            )
            current_active = current_clause
            continue

        m_point = RE_POINT.match(s)
        if m_point and (current_clause is not None or current_article is not None):
            ordinal += 1
            letter = m_point.group(1).lower()
            parent = current_clause or current_article
            assert parent is not None
            label = f"Điểm {letter}"
            code = f"{parent.unit_code}_diem_{_slug(letter)}"
            path = f"{parent.hierarchy_path} > Điểm {letter}"
            point_unit = _append_unique(
                ParsedUnit(
                    unit_code=code,
                    parent_code=parent.unit_code,
                    unit_type="point",
                    unit_label=label,
                    hierarchy_path=path,
                    depth=min(parent.depth + 1, 5),
                    ordinal=ordinal,
                    content_text=s,
                    context_json=_make_context(label, path),
                )
            )
            current_active = point_unit
            continue

        # Continuation text attaches to currently open structural unit
        if current_active is not None:
            current_active.content_text = f"{current_active.content_text}\n{s}"

    if apply_segmentation:
        for unit in units:
            unit.content_segmented = segment_vietnamese(unit.content_text)
    else:
        for unit in units:
            unit.content_segmented = unit.content_text
    return units


def _compose_target_unit_code(
    point_str: str | None,
    clause_str: str | None,
    article_str: str | None,
) -> str | None:
    parts: list[str] = []
    if article_str:
        m = re.search(r"(\d+[a-z]?)", article_str, re.IGNORECASE)
        if m:
            parts.append(f"dieu_{_slug(m.group(1))}")
    if clause_str:
        m = re.search(r"(\d+[a-z]?)", clause_str, re.IGNORECASE)
        if m:
            parts.append(f"khoan_{_slug(m.group(1))}")
    if point_str:
        m = re.search(r"([a-zđ])$", point_str.strip(), re.IGNORECASE)
        if m:
            parts.append(f"diem_{_slug(m.group(1))}")
    return "_".join(parts) if parts else None


def extract_citations_and_amendments(
    cleaned_text: str,
    source_doc_number: str,
    effective_date: date | None = None,
    luocdo_edges: list[dict[str, Any]] | None = None,
) -> tuple[list[ParsedCitation], list[ParsedAmendment]]:
    """Extract legal graph citations and actionable unit-level amendments."""
    src_norm = normalize_doc_number(source_doc_number)
    citations: list[ParsedCitation] = []
    amendments: list[ParsedAmendment] = []
    seen_citations: set[tuple[str, str, str, str | None]] = set()
    seen_amendments: set[tuple[str, str, str | None, str]] = set()

    def _add_citation(
        src: str,
        tgt: str,
        rel: str,
        unit_code: str | None,
        evidence: str,
        origin: str,
    ) -> None:
        s_n = normalize_doc_number(src)
        t_n = normalize_doc_number(tgt)
        if not s_n or not t_n or s_n == t_n:
            return
        key = (s_n, t_n, rel, unit_code)
        if key in seen_citations:
            return
        seen_citations.add(key)
        citations.append(
            ParsedCitation(
                source_doc_number=s_n,
                target_doc_number=t_n,
                relation_type=rel,
                target_unit_code=unit_code,
                evidence_text=evidence[:300],
                source_origin=origin,
            )
        )

    def _add_amendment(
        tgt_doc: str,
        tgt_unit: str | None,
        action: str,
        evidence: str,
    ) -> None:
        t_n = normalize_doc_number(tgt_doc)
        if not src_norm or not t_n or src_norm == t_n:
            return
        key = (src_norm, t_n, tgt_unit, action)
        if key in seen_amendments:
            return
        seen_amendments.add(key)
        amendments.append(
            ParsedAmendment(
                amending_doc_number=src_norm,
                target_doc_number=t_n,
                target_unit_code=tgt_unit,
                action_type=action,
                effective_date=effective_date,
                evidence_text=evidence[:300],
            )
        )

    # 1. Structured Cong Bao luocdo graph edges
    for edge in luocdo_edges or []:
        other_num = edge.get("target_doc_number")
        rel = edge.get("relation_type", "CITES")
        direction = edge.get("direction", "outgoing")
        title = edge.get("target_title", "")
        if not other_num:
            continue
        if direction == "outgoing":
            _add_citation(src_norm, other_num, rel, None, title, "luocdo")
        else:
            _add_citation(other_num, src_norm, rel, None, title, "luocdo")

    # 2. Body regex extraction
    for m in RE_ACTION_AMEND.finditer(cleaned_text):
        unit_code = _compose_target_unit_code(m.group(1), m.group(2), m.group(3))
        tgt = m.group(4)
        _add_citation(src_norm, tgt, "AMENDS", unit_code, m.group(0), "body_regex")
        _add_amendment(tgt, unit_code, "AMEND", m.group(0))

    for m in RE_ACTION_REPEAL.finditer(cleaned_text):
        unit_code = _compose_target_unit_code(m.group(1), m.group(2), m.group(3))
        tgt = m.group(4)
        _add_citation(src_norm, tgt, "REPEALS", unit_code, m.group(0), "body_regex")
        _add_amendment(tgt, unit_code, "REPEAL", m.group(0))

    for m in RE_ACTION_REPLACE.finditer(cleaned_text):
        tgt = m.group(1)
        _add_citation(src_norm, tgt, "REPLACES", None, m.group(0), "body_regex")
        _add_amendment(tgt, None, "REPLACE", m.group(0))

    for m in RE_ACTION_GUIDE.finditer(cleaned_text):
        _add_citation(src_norm, m.group(1), "GUIDES", None, m.group(0), "body_regex")

    for m in RE_BASED_ON.finditer(cleaned_text):
        _add_citation(src_norm, m.group(1), "BASED_ON", None, m.group(0), "body_regex")

    return citations, amendments


def parse_document_bytes(
    data: bytes,
    file_format: str,
    meta: dict[str, Any],
    apply_segmentation: bool = True,
) -> ParsedDocument:
    """High-level entry point converting raw DOCX/PDF bytes + Cong Bao metadata into ParsedDocument."""
    raw_text = (
        extract_text_from_docx(data)
        if file_format == "docx"
        else extract_text_from_pdf(data)
    )
    cleaned = clean_congbao_text(raw_text)
    doc_number = normalize_doc_number(meta.get("doc_number", ""))
    doc_type = meta.get("doc_type", "")
    issued_date = meta.get("issued_date")
    meta_eff_date = meta.get("effective_date")

    eff = extract_effective_dates(
        cleaned_text=cleaned,
        metadata_effective_date=meta_eff_date,
        issued_date=issued_date,
        doc_type=doc_type,
    )
    units = parse_legal_hierarchy(
        cleaned,
        doc_meta={"doc_number": doc_number, "title": meta.get("title", "")},
        apply_segmentation=apply_segmentation,
    )
    citations, amendments = extract_citations_and_amendments(
        cleaned_text=cleaned,
        source_doc_number=doc_number,
        effective_date=eff.valid_from,
        luocdo_edges=meta.get("luocdo_edges"),
    )
    return ParsedDocument(
        doc_number=doc_number,
        doc_type=doc_type,
        title=meta.get("title", ""),
        issuing_body=meta.get("issuing_body", ""),
        signer=meta.get("signer", ""),
        issued_date=issued_date,
        effective_date=eff.valid_from,
        expiry_date=eff.valid_to,
        effective_date_source=eff.source,
        gazette_number=meta.get("gazette_number", ""),
        source_url=meta.get("page_url", ""),
        cleaned_text=cleaned,
        units=units,
        citations=citations,
        amendments=amendments,
        metadata_json={
            "effective_date_evidence": eff.evidence,
            "file_format": file_format,
            "congbao_id": meta.get("congbao_id"),
        },
    )
