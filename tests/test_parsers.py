"""Offline unit tests for Cong Bao HTML/RSS/sitemap crawling guards and Vietnamese legal parser."""

from __future__ import annotations

import io
from datetime import date

import pytest
from docx import Document as DocxDocument

from pipeline.crawler import (
    RateLimiter,
    assert_robots_compliant,
    parse_congbao_detail_html,
    parse_congbao_rss,
    parse_vbpl_sitemap,
)
from pipeline.parsers import (
    clean_congbao_text,
    extract_citations_and_amendments,
    extract_effective_dates,
    extract_text_from_docx,
    parse_legal_hierarchy,
)


def test_rss_empty_title_fallback_to_description():
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <item>
        <title></title>
        <description><![CDATA[Nghị định Quy định chính sách giảm thuế giá trị gia tăng]]></description>
        <pubDate>Mon, 30 Jun 2025 00:00:00 GMT</pubDate>
        <link>https://congbao.chinhphu.vn/van-ban/nghi-dinh-so-174-2025-nd-cp-470001.htm</link>
        <guid>https://congbao.chinhphu.vn/van-ban/nghi-dinh-so-174-2025-nd-cp-470001.htm</guid>
      </item>
    </channel></rss>"""
    items = parse_congbao_rss(rss_xml)
    assert len(items) == 1
    assert "giảm thuế giá trị gia tăng" in items[0].title
    assert items[0].congbao_id == "470001"
    assert items[0].pub_date is not None


def test_vbpl_robots_guard():
    assert_robots_compliant("https://vbpl.vn/sitemap.xml")
    with pytest.raises(PermissionError):
        assert_robots_compliant("https://vbpl.vn/api/v1/documents")
    with pytest.raises(PermissionError):
        assert_robots_compliant("https://vbpl.vn/Pages/vbpq-toanvan.aspx")


def test_parse_vbpl_sitemap():
    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://vbpl.vn/tw/Pages/test</loc><lastmod>2026-12-20</lastmod></url>
    </urlset>"""
    # Should raise because /Pages/ is forbidden in robots.txt!
    with pytest.raises(PermissionError):
        parse_vbpl_sitemap(xml)

    safe_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <sitemap><loc>https://vbpl.vn/sitemap-2026.xml</loc><lastmod>2026-12-20</lastmod></sitemap>
    </sitemapindex>"""
    entries = parse_vbpl_sitemap(safe_xml)
    assert len(entries) == 1
    assert entries[0].loc == "https://vbpl.vn/sitemap-2026.xml"
    assert entries[0].lastmod == "2026-12-20"


def test_parse_congbao_detail_html_with_bo_xung_typo():
    html = """
    <html><head><title>Test</title></head><body>
      <div class="popup__detail--thuoctinh">
        <div class="row"><span class="name">Loại văn bản</span><div class="value">Nghị định</div></div>
        <div class="row"><span class="name">Số, ký hiệu</span><div class="value">70/2025/NĐ-CP</div></div>
        <div class="row"><span class="name">Cơ quan ban hành</span><div class="value">CHÍNH PHỦ</div></div>
        <div class="row"><span class="name">Ngày ban hành</span><div class="value">20/03/2025</div></div>
        <div class="row"><span class="name">Ngày hiệu lực</span><div class="value"></div></div>
        <div class="row"><span class="name">Trích yếu</span><div class="value">Sửa đổi Nghị định 123/2020/NĐ-CP về hóa đơn</div></div>
      </div>
      <div class="popup__detail--luocdo">
        <div class="item--forr">
          <span class="text-l">Văn bản bị sửa đổi bổ xung/được đính chính [1]</span>
          <div class="box--child-for">
            <a href="/van-ban/nd-123-2020-12345.htm">Nghị định số 123/2020/NĐ-CP về hóa đơn, chứng từ</a>
          </div>
        </div>
      </div>
      <a href="https://g7.cdnchinhphu.vn/api/download/stream?Url=abc&amp;file_name=70_2025.docx">DOCX</a>
      <a href="https://congbaocdn.chinhphu.vn/2025/03/70_2025_signed.pdf">PDF</a>
    </body></html>"""
    meta = parse_congbao_detail_html(html, "https://congbao.chinhphu.vn/van-ban/nd-70-2025-99999.htm")
    assert meta.doc_number == "70/2025/NĐ-CP"
    assert meta.issued_date == date(2025, 3, 20)
    assert meta.effective_date is None
    assert meta.docx_url and meta.docx_url.endswith(".docx")
    assert meta.cdn_pdf_url and meta.cdn_pdf_url.endswith(".pdf")
    assert len(meta.luocdo_edges) == 1
    assert meta.luocdo_edges[0].relation_type == "AMENDS"
    assert meta.luocdo_edges[0].direction == "outgoing"
    assert meta.luocdo_edges[0].target_doc_number == "123/2020/NĐ-CP"


def test_rate_limiter_enforces_minimum_delay():
    now = [100.0]
    slept: list[float] = []

    def clock():
        return now[0]

    def sleeper(dt):
        slept.append(dt)
        now[0] += dt

    rl = RateLimiter(min_interval_sec=1.0, clock=clock, sleeper=sleeper)  # clamped to >= 2.0s
    assert rl.min_interval_sec == 2.0
    assert rl.wait("https://congbao.chinhphu.vn/a") == 0.0
    now[0] += 0.5
    waited = rl.wait("https://congbao.chinhphu.vn/b")
    assert pytest.approx(waited, abs=1e-6) == 1.5
    assert slept == [1.5]


def test_clean_congbao_text_and_hierarchy():
    raw = """Ký bởi: CÔNG BÁO NƯỚC CỘNG HÒA XÃ HỘI CHỦ NGHĨA VIỆT NAM
Cơ quan: VĂN PHÒNG CHÍNH PHỦ
Ngày ký: 2026-12-18 14:08:22 +07:00
CÔNG BÁO/Số 646-VBHN/Ngày 18-12-2026
32
Chương I
QUY ĐỊNH CHUNG
Mục 1. PHẠM VI
Điều 1. Phạm vi điều chỉnh
1. Nghị định này quy định về hóa đơn
điện tử khi bán hàng hóa.
a) Hóa đơn giá trị gia tăng;
b) Hóa đơn bán hàng.
2. Áp dụng đối với doanh nghiệp,
tổ chức kinh tế.
Điều 2. Hiệu lực thi hành
Nghị định này có hiệu lực thi hành từ ngày 01 tháng 07 năm 2024 đến hết ngày 31 tháng 12 năm 2024."""

    cleaned = clean_congbao_text(raw)
    assert "Ký bởi:" not in cleaned
    assert "CÔNG BÁO/Số" not in cleaned
    assert "32\n" not in cleaned

    units = parse_legal_hierarchy(cleaned, doc_meta={"doc_number": "72/2024/NĐ-CP"}, apply_segmentation=False)
    codes = [u.unit_code for u in units]
    assert "chuong_i" in codes
    assert "chuong_i_muc_1" in codes
    assert "dieu_1" in codes
    assert "dieu_1_khoan_1" in codes
    assert "dieu_1_khoan_1_diem_a" in codes
    assert "dieu_1_khoan_1_diem_b" in codes
    assert "dieu_1_khoan_2" in codes
    assert "dieu_2" in codes

    d1k1 = next(u for u in units if u.unit_code == "dieu_1_khoan_1")
    assert "hóa đơn điện tử khi bán hàng hóa." in d1k1.content_text
    assert d1k1.parent_code == "dieu_1"


def test_effective_date_extraction_variants():
    # 1. Explicit 6-month VAT reduction range -> half-open [2024-07-01, 2025-01-01)
    t_range = "Điều 2. Hiệu lực thi hành\nNghị định này có hiệu lực thi hành từ ngày 01 tháng 07 năm 2024 đến hết ngày 31 tháng 12 năm 2024."
    r1 = extract_effective_dates(t_range)
    assert r1.valid_from == date(2024, 7, 1)
    assert r1.valid_to == date(2025, 1, 1)
    assert r1.source == "body_range"

    # 2. Metadata takes precedence while still detecting expiry
    r2 = extract_effective_dates(t_range, metadata_effective_date=date(2024, 7, 2))
    assert r2.valid_from == date(2024, 7, 2)
    assert r2.valid_to == date(2025, 1, 1)
    assert r2.source == "metadata"

    # 3. Relative: 45 days after signing
    t_rel = "Điều 50. Hiệu lực thi hành\nLuật này có hiệu lực thi hành sau 45 ngày kể từ ngày ký."
    r3 = extract_effective_dates(t_rel, issued_date=date(2025, 1, 1))
    assert r3.valid_from == date(2025, 2, 15)
    assert r3.source == "body_relative"

    # 4. Immediate: from signing date
    t_imm = "Điều 3. Hiệu lực thi hành\nThông tư này có hiệu lực kể từ ngày ký."
    r4 = extract_effective_dates(t_imm, issued_date=date(2025, 5, 10))
    assert r4.valid_from == date(2025, 5, 10)
    assert r4.source == "body_immediate"

    # 5. VBHN preamble
    t_vbhn = "VĂN BẢN HỢP NHẤT\nThông tư số 153/2025/TT-BTC có hiệu lực kể từ ngày 01 tháng 01 năm 2026.\nCăn cứ Luật Quản lý thuế số 38/2019/QH14;"
    r5 = extract_effective_dates(t_vbhn, doc_type="Văn bản hợp nhất")
    assert r5.valid_from == date(2026, 1, 1)
    assert r5.source == "vbhn_preamble"


def test_extract_citations_and_amendments():
    text = """
    Căn cứ Luật Quản lý thuế số 38/2019/QH14;
    1. Sửa đổi, bổ sung khoản 2 Điều 9 của Nghị định số 123/2020/NĐ-CP như sau: ...
    2. Bãi bỏ điểm a khoản 1 Điều 19 của Nghị định số 123/2020/NĐ-CP.
    3. Thông tư này thay thế Thông tư số 78/2021/TT-BTC.
    """
    cits, amends = extract_citations_and_amendments(
        text, source_doc_number="70/2025/NĐ-CP", effective_date=date(2025, 6, 1)
    )
    cit_keys = {(c.target_doc_number, c.relation_type, c.target_unit_code) for c in cits}
    assert ("38/2019/QH14", "BASED_ON", None) in cit_keys
    assert ("123/2020/NĐ-CP", "AMENDS", "dieu_9_khoan_2") in cit_keys
    assert ("123/2020/NĐ-CP", "REPEALS", "dieu_19_khoan_1_diem_a") in cit_keys
    assert ("78/2021/TT-BTC", "REPLACES", None) in cit_keys
    assert any(a.action_type == "REPEAL" and a.target_unit_code == "dieu_19_khoan_1_diem_a" for a in amends)


def test_extract_text_from_in_memory_docx():
    doc = DocxDocument()
    doc.add_paragraph("Điều 1. Quy định về hóa đơn điện tử")
    tbl = doc.add_table(rows=1, cols=2)
    tbl.cell(0, 0).text = "Nhóm hàng"
    tbl.cell(0, 1).text = "8%"
    buf = io.BytesIO()
    doc.save(buf)
    txt = extract_text_from_docx(buf.getvalue())
    assert "Điều 1. Quy định về hóa đơn điện tử" in txt
    assert "Nhóm hàng | 8%" in txt
