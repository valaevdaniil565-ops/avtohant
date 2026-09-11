from io import BytesIO

from openpyxl import Workbook

from app.integrations.mcp_source_fetcher.server import _is_zip_bytes, _normalize_direct
from app.services.app_settings import (
    OWN_BENCH_DEFAULT_URL,
    OWN_BENCH_LEGACY_PUBLIC_URL,
    canonicalize_own_bench_source_url,
    is_known_own_bench_source_url,
    own_bench_source_url_variants,
)


EDITOR_URL = "https://disk.360.yandex.ru/edit/d/7R_zf935E8Nl7k94KhyH0SPegnqahzm72s0qoIz-cKg6ajFELWtLMHl0dw?from_public=1"


def test_canonicalize_own_bench_source_url_upgrades_public_snapshot():
    assert canonicalize_own_bench_source_url(OWN_BENCH_LEGACY_PUBLIC_URL) == OWN_BENCH_DEFAULT_URL
    assert canonicalize_own_bench_source_url(EDITOR_URL) == OWN_BENCH_DEFAULT_URL
    assert canonicalize_own_bench_source_url("") == OWN_BENCH_DEFAULT_URL


def test_known_own_bench_source_urls_include_editor_and_public_aliases():
    assert is_known_own_bench_source_url(OWN_BENCH_LEGACY_PUBLIC_URL)
    assert is_known_own_bench_source_url(EDITOR_URL)
    assert is_known_own_bench_source_url(OWN_BENCH_DEFAULT_URL)
    assert not is_known_own_bench_source_url("https://disk.360.yandex.ru/i/other-file")


def test_own_bench_source_url_variants_keep_legacy_and_live_editor():
    variants = own_bench_source_url_variants(OWN_BENCH_LEGACY_PUBLIC_URL)
    assert OWN_BENCH_LEGACY_PUBLIC_URL in variants
    assert OWN_BENCH_DEFAULT_URL in variants
    assert "https://disk.360.yandex.ru/edit/d/7R_zf935E8Nl7k94KhyH0SPegnqahzm72s0qoIz-cKg6ajFELWtLMHl0dw" in variants


def _xlsx_bytes() -> bytes:
    workbook = Workbook()
    sheet = workbook.active
    sheet["A1"] = "Имя"
    sheet["B1"] = "Роль"
    sheet["A2"] = "Иван Иванов"
    sheet["B2"] = "Python Developer"
    buffer = BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


def test_normalize_direct_sniffs_xlsx_from_zip_bytes():
    data = _xlsx_bytes()
    assert _is_zip_bytes(data)
    result = _normalize_direct(
        data,
        EDITOR_URL,
        "application/octet-stream",
        source_type="yandex_disk_public",
    )
    assert result.ok
    assert result.source_type == "direct_xlsx"
    assert result.items
    assert "Иван Иванов" in result.items[0].text
