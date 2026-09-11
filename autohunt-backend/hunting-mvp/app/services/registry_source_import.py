from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from app.integrations.mcp_source_fetcher.schemas import NormalizedItem
from app.services.link_extraction import extract_external_urls

REGISTRY_VACANCIES_COLUMN = "Ссылка на канал с вакансиями"
REGISTRY_BENCH_COLUMN = "Ссылка на бенч Вашей компании"
REGISTRY_COMPANY_COLUMN = "Какую компанию Вы представляете?"
<<<<<<< HEAD
=======
REGISTRY_COMPANY_COLUMN_ALIASES = (
    REGISTRY_COMPANY_COLUMN,
    "Компания",
    "Активные",
    "Название партнера",
    "Название партнёра",
)
REGISTRY_BENCH_COLUMN_ALIASES = (
    REGISTRY_BENCH_COLUMN,
    "Ссылка на бенч",
    "Бенч",
    "Bench",
)
REGISTRY_VACANCIES_COLUMN_ALIASES = (
    REGISTRY_VACANCIES_COLUMN,
    "Ссылка на вакансии",
    "Ссылка на канал вакансий",
    "Канал вакансий",
)

_COLUMN_ALIASES = {
    REGISTRY_COMPANY_COLUMN: REGISTRY_COMPANY_COLUMN_ALIASES,
    REGISTRY_BENCH_COLUMN: REGISTRY_BENCH_COLUMN_ALIASES,
    REGISTRY_VACANCIES_COLUMN: REGISTRY_VACANCIES_COLUMN_ALIASES,
}
>>>>>>> gitlab-backend/master

TARGET_COLUMNS = (
    REGISTRY_VACANCIES_COLUMN,
    REGISTRY_BENCH_COLUMN,
)


@dataclass(frozen=True)
class RegistrySourceCandidate:
    registry_row_index: int | None
    company_name: str
    column_name: str
    source_url: str


def parse_normalized_registry_row(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for raw_line in (text or "").splitlines():
        line = raw_line.strip()
        if not line or ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip()
        value = value.strip()
        if key:
            out[key] = value
    return out


<<<<<<< HEAD
=======
def _normalize_header(value: str) -> str:
    return " ".join(str(value or "").strip().lower().replace("ё", "е").split())


def _get_row_value(row: dict[str, str], column_name: str) -> str:
    aliases = _COLUMN_ALIASES.get(column_name, (column_name,))
    normalized_aliases = {_normalize_header(alias) for alias in aliases}
    for key, value in row.items():
        if _normalize_header(key) in normalized_aliases:
            return str(value or "").strip()
    return ""


>>>>>>> gitlab-backend/master
def extract_registry_source_candidates(
    items: Iterable[NormalizedItem],
    *,
    target_columns: tuple[str, ...] = TARGET_COLUMNS,
) -> list[RegistrySourceCandidate]:
    out: list[RegistrySourceCandidate] = []
    seen_urls: set[str] = set()

    for item in items:
        row = parse_normalized_registry_row(getattr(item, "text", "") or "")
        if not row:
            continue
<<<<<<< HEAD
        company_name = (row.get(REGISTRY_COMPANY_COLUMN) or "-").strip() or "-"
        row_index = getattr(item, "row_index", None)

        for column_name in target_columns:
            raw_cell = (row.get(column_name) or "").strip()
=======
        company_name = _get_row_value(row, REGISTRY_COMPANY_COLUMN) or "-"
        row_index = getattr(item, "row_index", None)

        for column_name in target_columns:
            raw_cell = _get_row_value(row, column_name)
>>>>>>> gitlab-backend/master
            if not raw_cell:
                continue
            for url in extract_external_urls(raw_cell):
                normalized_url = url.strip()
                if not normalized_url or normalized_url in seen_urls:
                    continue
                seen_urls.add(normalized_url)
                out.append(
                    RegistrySourceCandidate(
                        registry_row_index=row_index,
                        company_name=company_name,
                        column_name=column_name,
                        source_url=normalized_url,
                    )
                )

    return out
