"""Offline unit tests for the 2-tier Tax & E-Invoicing domain boundary filter."""

from __future__ import annotations

from pipeline.domain_filter import CandidateDocument, DomainFilter, normalize_doc_number


def test_normalize_doc_number():
    assert normalize_doc_number("123 / 2020 / nd-cp") == "123/2020/NĐ-CP"
    assert normalize_doc_number("  78/2021/tt–btc ") == "78/2021/TT-BTC"


def test_seed_document_accepted_at_hop_0():
    f = DomainFilter()
    dec = f.evaluate(CandidateDocument(doc_number="123/2020/NĐ-CP", title="Quy định hóa đơn"))
    assert dec.accepted is True
    assert dec.reason == "seed_document"
    assert dec.hop == 0


def test_tax_circular_accepted_by_issuer_and_keyword():
    f = DomainFilter()
    dec = f.evaluate(
        CandidateDocument(
            doc_number="100/2025/TT-BTC",
            title="Hướng dẫn về thuế giá trị gia tăng và hóa đơn điện tử",
            issuing_body="BỘ TÀI CHÍNH",
        )
    )
    assert dec.accepted is True
    assert dec.reason == "issuer_and_keyword"


def test_non_tax_mof_fee_circular_rejected():
    f = DomainFilter()
    dec = f.evaluate(
        CandidateDocument(
            doc_number="73/2026/VBHN-TT-BTC",
            title="Hợp nhất Thông tư Quy định mức thu, chế độ thu, nộp một số khoản phí, lệ phí thuộc lĩnh vực văn hóa, thể thao, du lịch",
            issuing_body="BỘ TÀI CHÍNH",
            referenced_doc_numbers=("38/2019/QH14",),
        )
    )
    assert dec.accepted is False
    assert "noise_fee_generic_citation" in dec.reason


def test_bounded_citation_hop_limit():
    f = DomainFilter(max_hops=2)
    c = CandidateDocument(
        doc_number="50/2025/TT-BTC",
        title="Sửa đổi một số quy định liên quan",
        issuing_body="BỘ TÀI CHÍNH",
        referenced_doc_numbers=("123/2020/NĐ-CP",),
    )
    assert f.evaluate(c, hop=1).accepted is True
    assert f.evaluate(c, hop=2).accepted is True
    too_far = f.evaluate(c, hop=3)
    assert too_far.accepted is False
    assert "exceeds_max_hops" in too_far.reason


def test_disallowed_issuer_rejected_without_seed_match():
    f = DomainFilter()
    dec = f.evaluate(
        CandidateDocument(
            doc_number="140/2026/TT-BXD",
            title="Quản lý khai thác vận tải đường sắt",
            issuing_body="BỘ XÂY DỰNG",
        )
    )
    assert dec.accepted is False
    assert dec.reason.startswith("disallowed_issuer")
