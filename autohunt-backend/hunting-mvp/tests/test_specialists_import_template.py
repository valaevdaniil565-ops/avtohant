from io import BytesIO

from openpyxl import load_workbook

from app.integrations.mcp_source_fetcher.normalizers import xlsx_bytes_to_items_with_summary
from backend.app.api.routes.imports import SPECIALIST_TEMPLATE_HEADERS, _build_specialists_template_xlsx


def test_specialists_import_template_has_expected_headers():
    data = _build_specialists_template_xlsx()
    workbook = load_workbook(BytesIO(data), read_only=True)
    sheet = workbook.active

    headers = [cell.value for cell in next(sheet.iter_rows(min_row=1, max_row=1))]

    assert headers == SPECIALIST_TEMPLATE_HEADERS
    assert sheet.title == "bench"


def test_specialists_import_template_is_readable_by_normalizer():
    data = _build_specialists_template_xlsx()

    items, summary = xlsx_bytes_to_items_with_summary(data, "template://specialists", max_items=10)

    assert summary["items_count"] >= 1
    first = items[0].metadata["structured_fields"]
    assert first["company"] == "База кандидатов"
    assert first["name"] == "Михаил Р."
    assert first["role"] == "Тестировщик (QA): ручное тестирование"
    assert first["rate_min"] == 2100
    assert first["resume_url"] == "https://disk.360.yandex.ru/d/EQpi7VsQwGSoIw"
