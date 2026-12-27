"""Two-tier domain boundary filter keeping ingestion strictly inside Tax & E-Invoicing law."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import Iterable

from pipeline.seed_catalog import SEED_DOC_NUMBERS


def normalize_doc_number(raw: str) -> str:
    """Normalize Vietnamese legal document numbers (e.g. '123 / 2020 / nd-cp' -> '123/2020/NĐ-CP')."""
    if not raw:
        return ""
    text = unicodedata.normalize("NFC", raw).strip().upper()
    text = re.sub(r"[\u2010-\u2015\u2212]", "-", text)
    text = re.sub(r"\s*/\s*", "/", text)
    text = re.sub(r"\s*-\s*", "-", text)
    text = re.sub(r"\s+", " ", text)
    # Normalize ASCII ND-CP / QD / HD / etc. variants for consistent graph matching
    text = re.sub(r"/ND-CP\b", "/NĐ-CP", text)
    text = re.sub(r"/VBHN-ND-CP\b", "/VBHN-NĐ-CP", text)
    text = re.sub(r"/NQ-HDND\b", "/NQ-HĐND", text)
    return text


def _fold_ascii(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text.replace("đ", "d").replace("Đ", "D"))
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch)).lower()


ALLOWED_ISSUER_TOKENS: tuple[str, ...] = (
    "bo tai chinh",
    "chinh phu",
    "quoc hoi",
    "uy ban thuong vu quoc hoi",
    "thu tuong chinh phu",
    "tong cuc thue",
    "cuc thue",
    "van phong quoc hoi",
    "chu tich nuoc",
)

POSITIVE_TAX_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (label, re.compile(pattern, re.IGNORECASE))
    for label, pattern in (
        ("thue_gtgt", r"thuế\s+giá\s+trị\s+gia\s+tăng|\bgtgt\b"),
        ("thue_tndn", r"thuế\s+thu\s+nhập\s+doanh\s+nghiệp|\btndn\b"),
        ("thue_tncn", r"thuế\s+thu\s+nhập\s+cá\s+nhân|\btncn\b"),
        ("quan_ly_thue", r"quản\s+lý\s+thuế"),
        ("hoa_don_dien_tu", r"hóa\s+đơn\s+điện\s+tử|hoá\s+đơn\s+điện\s+tử"),
        ("hoa_don_chung_tu", r"hóa\s+đơn,\s*chứng\s+từ|hoá\s+đơn,\s*chứng\s+từ"),
        ("khai_nop_hoan_thue", r"\b(khai|kê\s+khai|nộp|hoàn|miễn|giảm|truy\s+thu|ấn\s+định)\s+thuế\b"),
        ("dang_ky_thue", r"đăng\s+ký\s+thuế|mã\s+số\s+thuế"),
        ("xu_phat_thue", r"xử\s+phạt\s+vi\s+phạm\s+hành\s+chính\s+về\s+thuế"),
        ("giam_tru_gia_canh", r"giảm\s+trừ\s+gia\s+cảnh"),
        ("thue_nha_thau", r"thuế\s+nhà\s+thầu"),
        ("thue_tieu_thu_dac_biet", r"thuế\s+tiêu\s+thụ\s+đặc\s+biệt"),
        ("thue_suat", r"thuế\s+suất"),
        ("chinh_sach_thue", r"chính\s+sách\s+thuế"),
        ("ho_kinh_doanh_thue", r"(hộ|cá\s+nhân)\s+kinh\s+doanh.*thuế|thuế.*(hộ|cá\s+nhân)\s+kinh\s+doanh"),
    )
)

# Non-tax Ministry of Finance noise patterns (e.g. sector fees, reserves, lottery, insurance)
NEGATIVE_NOISE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (label, re.compile(pattern, re.IGNORECASE))
    for label, pattern in (
        ("phi_van_hoa", r"phí,\s*lệ\s+phí\s+thuộc\s+lĩnh\s+vực\s+văn\s+hóa|thẩm\s+định\s+kịch\s+bản"),
        ("phi_duong_thuy", r"đường\s+thủy\s+nội\s+địa|đường\s+sắt|hàng\s+hải|hàng\s+không"),
        ("phi_giay_phep_nhnn", r"giấy\s+phép\s+thành\s+lập.*tổ\s+chức\s+tín\s+dụng"),
        ("tro_choi_dien_tu", r"trò\s+chơi\s+điện\s+tử\s+trên\s+mạng"),
        ("du_tru_quoc_gia", r"dự\s+trữ\s+quốc\s+gia"),
        ("xo_so", r"xổ\s+số\s+kiến\s+thiết|kinh\s+doanh\s+xổ\s+số"),
        ("bao_hiem_xe", r"bảo\s+hiểm\s+bắt\s+buộc\s+trách\s+nhiệm\s+dân\s+sự"),
        ("phi_moi_truong_tai_nguyen_khong_thue", r"lệ\s+phí\s+cấp\s+phép\s+thăm\s+dò\s+khoáng\s+sản"),
        ("hai_quan_thuan", r"phân\s+loại\s+hàng\s+hóa\s+xuất\s+khẩu.*phi\s+thuế"),
    )
)


@dataclass(frozen=True)
class CandidateDocument:
    doc_number: str = ""
    title: str = ""
    issuing_body: str = ""
    referenced_doc_numbers: tuple[str, ...] = ()
    body_snippet: str = ""


@dataclass(frozen=True)
class FilterDecision:
    accepted: bool
    reason: str
    hop: int
    matched_seeds: list[str] = field(default_factory=list)
    matched_keywords: list[str] = field(default_factory=list)


class DomainFilter:
    """Two-tier filter: (1) seed & citation graph hop <= max_hops, (2) issuer + keyword + noise guard."""

    def __init__(
        self,
        seed_doc_numbers: Iterable[str] = SEED_DOC_NUMBERS,
        max_hops: int = 2,
    ) -> None:
        self.seed_docs = {normalize_doc_number(d) for d in seed_doc_numbers if d}
        self.max_hops = max_hops

    def is_allowed_issuer(self, issuing_body: str) -> bool:
        if not issuing_body:
            # Allow empty issuer only when document explicitly matches a seed or citation graph
            return False
        folded = _fold_ascii(issuing_body)
        return any(token in folded for token in ALLOWED_ISSUER_TOKENS)

    def match_positive_keywords(self, text: str) -> list[str]:
        normalized = unicodedata.normalize("NFC", text or "")
        return [label for label, pat in POSITIVE_TAX_PATTERNS if pat.search(normalized)]

    def match_negative_noise(self, text: str) -> list[str]:
        normalized = unicodedata.normalize("NFC", text or "")
        return [label for label, pat in NEGATIVE_NOISE_PATTERNS if pat.search(normalized)]

    def evaluate(
        self,
        candidate: CandidateDocument,
        known_graph_docs: Iterable[str] = (),
        hop: int = 0,
    ) -> FilterDecision:
        doc_num = normalize_doc_number(candidate.doc_number)
        known = self.seed_docs | {normalize_doc_number(d) for d in known_graph_docs if d}
        refs = [normalize_doc_number(r) for r in candidate.referenced_doc_numbers if r]

        # Tier 1a: Exact match to seed list
        if doc_num and doc_num in self.seed_docs:
            return FilterDecision(
                accepted=True,
                reason="seed_document",
                hop=0,
                matched_seeds=[doc_num],
            )

        # Enforce hop boundary
        if hop > self.max_hops:
            return FilterDecision(
                accepted=False,
                reason=f"exceeds_max_hops:{hop}>{self.max_hops}",
                hop=hop,
            )

        combined_text = f"{candidate.title}\n{candidate.body_snippet}"
        pos_hits = self.match_positive_keywords(combined_text)
        neg_hits = self.match_negative_noise(candidate.title)
        matched_refs = sorted(set(r for r in refs if r in known))

        # Tier 1b: Explicit citation/amendment link to seed/known graph doc
        if matched_refs and self.is_allowed_issuer(candidate.issuing_body):
            # Exclude pure unrelated noise fees that merely cite Luật Quản lý thuế 38/2019 in preamble
            if neg_hits and not pos_hits:
                return FilterDecision(
                    accepted=False,
                    reason=f"noise_fee_generic_citation:{','.join(neg_hits)}",
                    hop=hop,
                    matched_seeds=matched_refs,
                )
            return FilterDecision(
                accepted=True,
                reason="bounded_citation_graph",
                hop=min(max(hop, 1), self.max_hops),
                matched_seeds=matched_refs,
                matched_keywords=pos_hits,
            )

        # Tier 2: Issuer + positive Tax/E-Invoice keyword filter (rejecting noise)
        if not self.is_allowed_issuer(candidate.issuing_body):
            return FilterDecision(
                accepted=False,
                reason=f"disallowed_issuer:{candidate.issuing_body or 'empty'}",
                hop=hop,
                matched_keywords=pos_hits,
            )

        if neg_hits and not pos_hits:
            return FilterDecision(
                accepted=False,
                reason=f"noise_pattern:{','.join(neg_hits)}",
                hop=hop,
            )

        if pos_hits:
            # Guard against fee circulars whose title has "thuế" nowhere and only mentions noise
            if neg_hits and len(pos_hits) == 1 and pos_hits[0] == "quan_ly_thue":
                return FilterDecision(
                    accepted=False,
                    reason=f"noise_dominant:{','.join(neg_hits)}",
                    hop=hop,
                    matched_keywords=pos_hits,
                )
            return FilterDecision(
                accepted=True,
                reason="issuer_and_keyword",
                hop=hop,
                matched_keywords=pos_hits,
            )

        return FilterDecision(
            accepted=False,
            reason="no_domain_keyword_match",
            hop=hop,
        )
