"""Canonical seed documents and verified Cong Bao endpoints for Tax & E-Invoicing law."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SeedDocument:
    doc_number: str
    title: str
    group: str
    doc_type: str


# Core Vietnamese Tax & E-Invoicing corpus seeds (Laws, Resolutions, Decrees, Circulars)
TAX_SEED_DOCUMENTS: tuple[SeedDocument, ...] = (
    # Tax Administration
    SeedDocument("38/2019/QH14", "Luật Quản lý thuế", "tax_admin", "Luật"),
    SeedDocument("56/2024/QH15", "Luật sửa đổi Luật Quản lý thuế và các luật tài chính", "tax_admin", "Luật"),
    SeedDocument("126/2020/NĐ-CP", "Quy định chi tiết một số điều của Luật Quản lý thuế", "tax_admin", "Nghị định"),
    SeedDocument("91/2022/NĐ-CP", "Sửa đổi, bổ sung một số điều của Nghị định 126/2020/NĐ-CP", "tax_admin", "Nghị định"),
    SeedDocument("125/2020/NĐ-CP", "Quy định xử phạt vi phạm hành chính về thuế, hóa đơn", "tax_penalty", "Nghị định"),
    SeedDocument("80/2021/TT-BTC", "Hướng dẫn thi hành một số điều của Luật Quản lý thuế và NĐ 126/2020", "tax_admin", "Thông tư"),
    # E-Invoicing
    SeedDocument("123/2020/NĐ-CP", "Quy định về hóa đơn, chứng từ", "einvoice", "Nghị định"),
    SeedDocument("70/2025/NĐ-CP", "Sửa đổi, bổ sung một số điều của Nghị định 123/2020/NĐ-CP về hóa đơn, chứng từ", "einvoice", "Nghị định"),
    SeedDocument("78/2021/TT-BTC", "Hướng dẫn thực hiện Luật Quản lý thuế và NĐ 123/2020 về hóa đơn, chứng từ", "einvoice", "Thông tư"),
    SeedDocument("32/2025/TT-BTC", "Hướng dẫn thực hiện Luật Quản lý thuế, NĐ 123/2020 và NĐ 70/2025 về hóa đơn", "einvoice", "Thông tư"),
    # Value-Added Tax (VAT / GTGT) & temporary 10% -> 8% reductions
    SeedDocument("13/2008/QH12", "Luật Thuế giá trị gia tăng", "vat", "Luật"),
    SeedDocument("31/2013/QH13", "Luật sửa đổi, bổ sung một số điều của Luật Thuế giá trị gia tăng", "vat", "Luật"),
    SeedDocument("48/2024/QH15", "Luật Thuế giá trị gia tăng (2024)", "vat", "Luật"),
    SeedDocument("15/2022/NĐ-CP", "Quy định chính sách miễn, giảm thuế theo NQ 43/2022/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("44/2023/NĐ-CP", "Quy định chính sách giảm thuế GTGT theo NQ 101/2023/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("94/2023/NĐ-CP", "Quy định chính sách giảm thuế GTGT theo NQ 110/2023/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("72/2024/NĐ-CP", "Quy định chính sách giảm thuế GTGT theo NQ 142/2024/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("180/2024/NĐ-CP", "Quy định chính sách giảm thuế GTGT theo NQ 174/2024/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("174/2025/NĐ-CP", "Quy định chính sách giảm thuế GTGT theo NQ 204/2025/QH15", "vat_reduction", "Nghị định"),
    SeedDocument("219/2013/TT-BTC", "Hướng dẫn thi hành Luật Thuế giá trị gia tăng", "vat", "Thông tư"),
    # Corporate Income Tax (CIT / TNDN)
    SeedDocument("14/2008/QH12", "Luật Thuế thu nhập doanh nghiệp", "cit", "Luật"),
    SeedDocument("32/2013/QH13", "Luật sửa đổi, bổ sung một số điều của Luật Thuế thu nhập doanh nghiệp", "cit", "Luật"),
    SeedDocument("67/2025/QH15", "Luật Thuế thu nhập doanh nghiệp (2025)", "cit", "Luật"),
    # Personal Income Tax (PIT / TNCN) & Household Business Tax
    SeedDocument("04/2007/QH12", "Luật Thuế thu nhập cá nhân", "pit", "Luật"),
    SeedDocument("26/2012/QH13", "Luật sửa đổi, bổ sung một số điều của Luật Thuế thu nhập cá nhân", "pit", "Luật"),
    SeedDocument("954/2020/UBTVQH14", "Điều chỉnh mức giảm trừ gia cảnh của thuế TNCN", "pit", "Nghị quyết"),
    SeedDocument("111/2013/TT-BTC", "Hướng dẫn thực hiện Luật Thuế thu nhập cá nhân", "pit", "Thông tư"),
    SeedDocument("40/2021/TT-BTC", "Hướng dẫn thuế GTGT, thuế TNCN và quản lý thuế đối với hộ kinh doanh, cá nhân kinh doanh", "pit_household", "Thông tư"),
)

SEED_DOC_NUMBERS: frozenset[str] = frozenset(d.doc_number for d in TAX_SEED_DOCUMENTS)

# Verified live endpoints on congbao.chinhphu.vn (robots.txt: Allow: /)
CONGBAO_BASE_URL = "https://congbao.chinhphu.vn"
CONGBAO_RSS_URL = "https://congbao.chinhphu.vn/cac-van-ban-moi-ban-hanh.rss"
CONGBAO_SEARCH_API_URL = "https://api-searchcongbao.chinhphu.vn/search/van-ban"
CONGBAO_LIST_ENDPOINTS: tuple[tuple[str, str], ...] = (
    ("bo_tai_chinh", "https://congbao.chinhphu.vn/van-ban-dang-cong-bao/bo-tai-chinh-c10.htm"),
    ("chinh_phu", "https://congbao.chinhphu.vn/van-ban-dang-cong-bao/chinh-phu-c1.htm"),
    ("quoc_hoi", "https://congbao.chinhphu.vn/van-ban-dang-cong-bao/quoc-hoi-c31.htm"),
    ("ubtvqh", "https://congbao.chinhphu.vn/van-ban-dang-cong-bao/uy-ban-thuong-vu-quoc-hoi-c28.htm"),
    ("vbhn", "https://congbao.chinhphu.vn/van-ban-dang-cong-bao/van-ban-hop-nhat-l7.htm"),
)

# Public sitemap ONLY (vbpl.vn robots.txt forbids /api/ and /Pages/)
VBPL_SITEMAP_URL = "https://vbpl.vn/sitemap.xml"
