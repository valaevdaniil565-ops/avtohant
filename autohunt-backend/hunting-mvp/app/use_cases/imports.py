from __future__ import annotations

import hashlib
import os
<<<<<<< HEAD
=======
import re
from datetime import datetime, timezone
>>>>>>> gitlab-backend/master
from pathlib import Path
from dataclasses import dataclass, field
from typing import Any, Literal

<<<<<<< HEAD
=======
from sqlalchemy import text

>>>>>>> gitlab-backend/master
from app.db.repo import Repo, build_search_text
from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
from app.integrations.mcp_source_fetcher.normalizers import (
    csv_bytes_to_items_with_summary,
    docx_bytes_to_text,
    html_to_text,
    pdf_bytes_to_text,
    xlsx_bytes_to_items_with_summary,
)
from app.integrations.mcp_source_fetcher.schemas import NormalizedItem
from app.llm.ollama_client import OllamaClient
from app.llm.pre_classifier import decide_hybrid_classification, normalize_short_bench_line, pre_classify_bench_line, split_line_wise_bench_items
<<<<<<< HEAD
from app.llm.prompts import CLASSIFICATION_SYSTEM_PROMPT_V2, SPECIALIST_EXTRACTION_PROMPT_V2, VACANCY_EXTRACTION_PROMPT_V2
=======
from app.llm.prompts import CLASSIFICATION_SYSTEM_PROMPT_V2, SPECIALIST_EXTRACTION_PROMPT_V2, VACANCY_EXTRACTION_PROMPT_V2, with_strict_role_dictionary
>>>>>>> gitlab-backend/master
from app.pipeline import build_fallback_specialist_item, build_fallback_vacancy_item, preprocess_for_llm
from app.services.availability import resolve_specialist_is_available
from app.services.link_extraction import extract_external_urls
from app.services.partner_companies import detect_partner_company_mention, load_partner_company_names, upsert_partner_company_mentions
<<<<<<< HEAD
=======
from app.services.role_catalog import load_role_dictionary
from app.services.text_safety import normalize_payload_for_storage, normalize_text_for_storage
from app.services.vacancy_lifecycle import resolve_vacancy_expiration_action
>>>>>>> gitlab-backend/master
from app.use_cases import extraction as extraction_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases import source_trace as source_trace_use_cases
from app.use_cases.entities import _resolve_own_bench_url


ImportKind = Literal["text", "url", "file", "telegram"]
ForcedType = Literal["VACANCY", "BENCH"] | None
<<<<<<< HEAD
BenchOrigin = Literal["own", "partner"] | None
=======
BenchOrigin = Literal["own", "partner", "talentix"] | None
OUR_FUNNEL_PARTNER_NAME = "наша воронка"


def is_manual_run_import(job_id: str | None, *, manual_run: bool = False) -> bool:
    return bool(manual_run) or str(job_id or "") == "manual_run_vacancy"


def build_manual_run_source_meta(
    base: dict[str, Any] | None,
    *,
    added_by_name: str | None = None,
    added_by_user_id: str | None = None,
) -> dict[str, Any]:
    meta = dict(base or {})
    added_name = str(added_by_name or meta.get("added_by_name") or "").strip()
    added_user_id = str(added_by_user_id or meta.get("added_by_user_id") or "").strip()
    meta.update(
        {
            "source_display": meta.get("source_display") or "Ручной прогон",
            "manual_run": True,
            "partner_company": OUR_FUNNEL_PARTNER_NAME,
            "partner_name": OUR_FUNNEL_PARTNER_NAME,
            "added_at": meta.get("added_at") or datetime.now(timezone.utc).isoformat(),
        }
    )
    if added_name:
        meta["added_by_name"] = added_name
    if added_user_id:
        meta["added_by_user_id"] = added_user_id
    return meta
>>>>>>> gitlab-backend/master


@dataclass
class ImportSummary:
    vacancies: int = 0
    specialists: int = 0
<<<<<<< HEAD
=======
    new_specialists: int = 0
    changed_specialists: int = 0
    deleted_specialists: int = 0
>>>>>>> gitlab-backend/master
    skipped: int = 0
    hidden: int = 0
    errors: list[str] = field(default_factory=list)
    entity_refs: list[dict[str, str]] = field(default_factory=list)
<<<<<<< HEAD
=======
    new_vacancy_notifications: list[dict[str, Any]] = field(default_factory=list)
>>>>>>> gitlab-backend/master


@dataclass
class TraceContext:
    channel_id: int
    message_id: int
    chat_title: str | None
    sender_id: int | None
    sender_name: str | None
    message_url: str | None
    manager_name: str
    source_kind: str
    source_sender_name: str | None = None
    message_date: str | None = None
    edited_at: str | None = None
    raw_entities: list[dict[str, Any]] | None = None


def _safe_embed(ollama: OllamaClient, text_value: str) -> list[float] | None:
<<<<<<< HEAD
=======
    if _env_flag("SKIP_EMBEDDINGS"):
        return None
>>>>>>> gitlab-backend/master
    try:
        return ollama.embed(text_value)
    except Exception:
        return None


<<<<<<< HEAD
=======
def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "y", "on"}


def _import_matching_enabled(
    kind: ImportKind | None = None,
    forced_type: ForcedType = None,
    bench_origin: BenchOrigin = None,
    *,
    manual_run: bool = False,
) -> bool:
    if manual_run or _env_flag("SKIP_IMPORT_MATCHING"):
        return False
    # Telegram vacancies land in the inbox tab; matching runs from the UI button or at 08:00.
    if kind == "telegram":
        return False
    # Large Excel/CSV bench uploads can contain 1000+ people. Running reverse matching
    # for every row inside the HTTP request starves DB/API workers and can break login.
    if kind == "file" and forced_type == "BENCH":
        return False
    return True


def _use_fast_vacancy_parse(*, is_manual_run: bool = False, kind: ImportKind | None = None) -> bool:
    if is_manual_run:
        return True
    if kind != "telegram":
        return False
    return os.getenv("TELEGRAM_FAST_PARSE", "true").strip().lower() in {"1", "true", "yes", "y", "on"}


>>>>>>> gitlab-backend/master
def _synthetic_channel_id(job_id: str) -> int:
    return -1 * int(hashlib.sha256(f"web-import:{job_id}".encode("utf-8")).hexdigest()[:12], 16)


<<<<<<< HEAD
def _units_from_text(text_in: str) -> list[dict[str, Any]]:
    split_lines = split_line_wise_bench_items(text_in)
    if split_lines:
        return [
            {
                "text": text,
                "source_type": "web_text_split",
                "external_url": None,
                "external_kind": None,
                "external_locator": f"line:{line_idx}",
                "source_meta": {"line_index": line_idx, "parsing_mode": "line_wise_bench_list"},
            }
            for line_idx, text in split_lines
        ]
=======
def _units_from_text(text_in: str, *, forced_type: ForcedType = None) -> list[dict[str, Any]]:
    if str(forced_type or "").strip().upper() != "VACANCY":
        split_lines = split_line_wise_bench_items(text_in)
        if split_lines:
            return [
                {
                    "text": text,
                    "source_type": "web_text_split",
                    "external_url": None,
                    "external_kind": None,
                    "external_locator": f"line:{line_idx}",
                    "source_meta": {"line_index": line_idx, "parsing_mode": "line_wise_bench_list"},
                }
                for line_idx, text in split_lines
            ]
>>>>>>> gitlab-backend/master
    return [
        {
            "text": text_in,
            "source_type": "web_text",
            "external_url": None,
            "external_kind": None,
            "external_locator": None,
            "source_meta": {},
        }
    ]


def _expand_item_text(source_type: str, text: str, row_index: int | None) -> list[tuple[str, int | None]]:
    if source_type in ("google_sheet", "direct_csv", "direct_xlsx"):
        return []
    candidate_lines = split_line_wise_bench_items(text)
    if not candidate_lines:
        return []
    out: list[tuple[str, int | None]] = []
    for local_i, value in candidate_lines:
        idx = (row_index + local_i - 1) if row_index is not None else local_i
        out.append((value, idx))
    return out


def _compose_external_text(base_text: str, external_text: str, url: str, kind: str, row_index: int | None) -> str:
    row_line = f"Row: {row_index}\n" if row_index is not None else ""
    ext_part = (
        f"External source kind: {kind}\n"
        f"External source URL: {url}\n"
        f"{row_line}\n"
        f"{external_text.strip()}"
    ).strip()
    if not (base_text or "").strip():
        return ext_part
    return f"{base_text.strip()}\n\n---\n{ext_part}"


<<<<<<< HEAD
=======
def _specialist_source_meta_with_name(base_meta: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
    """Имя из таблицы/текста должно попасть в source_meta, иначе карточка его теряет."""
    meta = dict(base_meta or {})
    name = str(item.get("name") or "").strip()
    if not name or name in {"-", "—", ".", "/"}:
        return meta
    meta["source_person_name"] = name
    structured = dict(meta.get("structured_fields") or {}) if isinstance(meta.get("structured_fields"), dict) else {}
    if not str(structured.get("name") or "").strip() or str(structured.get("name") or "").strip().casefold() in {"бенч", "наш бенч", "bench"}:
        structured["name"] = name
        meta["structured_fields"] = structured
    return meta


>>>>>>> gitlab-backend/master
def _extract_resume_url(structured_fields: dict[str, Any] | None, raw_text: str) -> str:
    if structured_fields:
        for key in ("resume_url", "cv_url", "portfolio_url"):
            value = str(structured_fields.get(key) or "").strip()
            if value:
                return value
    urls = extract_external_urls(raw_text)
    non_telegram = [url for url in urls if "t.me/" not in url.lower()]
    return non_telegram[0] if non_telegram else ""


<<<<<<< HEAD
=======
_TALENTIX_ALLOWED_LABEL_RE = re.compile(r"(?i)(?:^|[^\wа-яё])(резерв(?:\s+т[её]пл(?:ый|ая|ое|ые)?)?|проверенн(?:ый|ая|ое|ые))(?:[^\wа-яё]|$)")


def _talentix_has_allowed_label(source_meta: dict[str, Any] | None, raw_text: str) -> bool:
    meta = source_meta if isinstance(source_meta, dict) else {}
    structured = meta.get("structured_fields") if isinstance(meta.get("structured_fields"), dict) else {}
    row_map = meta.get("row_map") if isinstance(meta.get("row_map"), dict) else {}
    values: list[str] = []
    for source in (structured, row_map):
        for key, value in source.items():
            key_text = str(key or "").lower()
            if key_text in {"talentix_labels", "availability", "description", "status", "stage", "label", "labels", "tag", "tags"} or re.search(r"метк|тег|label|tag|status|stage|статус|воронк|этап|комментар", key_text):
                values.append(str(value or ""))
    if not values:
        values.append(raw_text)
    haystack = " ".join(values)
    return bool(_TALENTIX_ALLOWED_LABEL_RE.search(haystack))


>>>>>>> gitlab-backend/master
def _load_external_resume_text(
    source_fetcher: MCPSourceFetcherClient | None,
    resume_url: str,
    cache: dict[str, str],
) -> str:
<<<<<<< HEAD
=======
    if _env_flag("SKIP_EXTERNAL_RESUME_FETCH"):
        return ""
>>>>>>> gitlab-backend/master
    normalized_url = str(resume_url or "").strip()
    if not source_fetcher or not normalized_url:
        return ""
    cached = cache.get(normalized_url)
    if cached is not None:
        return cached
    try:
        result = source_fetcher.fetch_url(normalized_url)
    except Exception:
        cache[normalized_url] = ""
        return ""
    if not result.ok:
        cache[normalized_url] = ""
        return ""
    parts = [str(item.text or "").strip() for item in result.items if str(item.text or "").strip()]
    cache[normalized_url] = "\n\n".join(parts[:8]).strip()
    return cache[normalized_url]


<<<<<<< HEAD
_TELEGRAM_VACANCY_FORCE_MARKERS = (
    "ставка",
    "грейд",
    "локация",
    "формат",
    "требования",
    "обязанности",
    "стек",
    "ищем",
    "вакансия",
    "опыт",
    "remote",
    "fulltime",
    "python",
    "java",
    "golang",
    "go ",
    "devops",
    "qa",
    "analyst",
    "frontend",
    "backend",
    "fullstack",
)
_TELEGRAM_VACANCY_SKIP_MARKERS = (
    "всем отличной недели",
    "держите заряд",
    "обновили ставку",
    "всем спасибо",
    "позиция закрыта",
    "вакансия закрыта",
    "набор на стопе",
    "продолжаем поиск кандидатов",
    "еще +1 резюме нужно",
    "еще 1 резюме нужно",
)


=======
>>>>>>> gitlab-backend/master
_CLOSED_VACANCY_MARKERS = (
    "закрыт",
    "закрыта",
    "закрыто",
    "закрыты",
    "вакансия закрыта",
    "позиция закрыта",
    "стоп",
    "closed",
    "on hold",
    "неактуально",
)


<<<<<<< HEAD
def _should_force_telegram_vacancy(raw_text: str, trace_source_kind: str | None) -> bool:
    if trace_source_kind not in {"vacancy", "channel", "telegram_message"}:
        return False
    normalized = normalize_short_bench_line(raw_text).lower()
    if not normalized or len(normalized) < 20:
        return False
    if any(marker in normalized for marker in _TELEGRAM_VACANCY_SKIP_MARKERS):
        return False
    if any(marker in normalized for marker in _TELEGRAM_VACANCY_FORCE_MARKERS):
        return True
    if "#" in normalized and any(char.isdigit() for char in normalized):
        return True
    return False


=======
>>>>>>> gitlab-backend/master
def _detect_closed_telegram_vacancy(raw_text: str, raw_entities: list[dict[str, Any]] | None) -> tuple[bool, str | None]:
    if not raw_text or not raw_entities:
        return False, None

    strike_segments: list[tuple[int, str]] = []
    for entity in raw_entities:
        if not isinstance(entity, dict):
            continue
        entity_type = str(entity.get("_") or entity.get("type") or "").strip().lower()
        if "strike" not in entity_type:
            continue
        try:
            offset = int(entity.get("offset") or 0)
            length = int(entity.get("length") or 0)
        except Exception:
            continue
        if length <= 0:
            continue
        segment = raw_text[offset : offset + length].strip()
        if segment:
            strike_segments.append((offset, segment))

    if not strike_segments:
        return False, None

    total_struck_chars = sum(len(segment) for _, segment in strike_segments)
    combined_struck = "\n".join(segment for _, segment in strike_segments).lower()
    if any(marker in combined_struck for marker in _CLOSED_VACANCY_MARKERS):
        return True, "telegram_strikethrough:closed_marker"

    if any(offset <= 220 and len(segment) >= 8 for offset, segment in strike_segments):
        return True, "telegram_strikethrough:header"

    if total_struck_chars >= 30:
        return True, "telegram_strikethrough:length"

    return False, None


<<<<<<< HEAD
def _units_from_url(url: str, client: MCPSourceFetcherClient) -> tuple[list[dict[str, Any]], list[str]]:
=======
def _units_from_url(url: str, client: MCPSourceFetcherClient, *, base_text: str = "") -> tuple[list[dict[str, Any]], list[str]]:
>>>>>>> gitlab-backend/master
    res = client.fetch_url(url)
    if not res.ok:
        raise RuntimeError(res.error or "URL import failed")
    units: list[dict[str, Any]] = []
    statuses: list[str] = []
    built = 0
    for item in res.items:
        expanded = _expand_item_text(res.source_type, item.text, item.row_index)
        if not expanded:
            expanded = [(item.text, item.row_index)]
        for expanded_text, expanded_idx in expanded:
            built += 1
            units.append(
                {
<<<<<<< HEAD
                    "text": _compose_external_text("", expanded_text, res.source_url, res.source_type, expanded_idx),
=======
                    "text": _compose_external_text(base_text, expanded_text, res.source_url, res.source_type, expanded_idx),
>>>>>>> gitlab-backend/master
                    "source_type": "web_url",
                    "external_url": res.source_url,
                    "external_kind": res.source_type,
                    "external_locator": f"row:{expanded_idx}" if expanded_idx is not None else None,
                    "source_meta": {
                        "external_url": res.source_url,
                        "external_type": res.source_type,
                        "external_row_index": expanded_idx,
                        "external_metadata": item.metadata,
                        "entity_hint": (item.metadata or {}).get("entity_hint"),
                        "structured_fields": (item.metadata or {}).get("structured_fields"),
                        "table_name": (item.metadata or {}).get("table_name"),
                        "sheet_name": (item.metadata or {}).get("sheet_name") or (item.metadata or {}).get("table_name"),
                        "sheet_index": (item.metadata or {}).get("sheet_index"),
                        "table_index": (item.metadata or {}).get("table_index"),
                        "header_row_index": (item.metadata or {}).get("header_row_index"),
                        "row_map": (item.metadata or {}).get("row_map"),
                        "confidence": (item.metadata or {}).get("confidence"),
                        "confidence_reason": (item.metadata or {}).get("confidence_reason"),
                    },
                }
            )
    statuses.append(f"{url} -> {res.source_type}, items={built}")
    return units, statuses


def _normalize_file_items(data: bytes, *, file_name: str, mime_type: str, source_ref: str) -> tuple[list[NormalizedItem], dict[str, Any] | None]:
    name = file_name.lower()
    if mime_type.startswith("text/csv") or name.endswith(".csv"):
        return csv_bytes_to_items_with_summary(data, source_ref)
    if "spreadsheetml.sheet" in mime_type or name.endswith(".xlsx"):
        return xlsx_bytes_to_items_with_summary(data, source_ref)
    if "wordprocessingml.document" in mime_type or name.endswith(".docx"):
        txt = docx_bytes_to_text(data)
        return ([NormalizedItem(text=txt, metadata={"source_url": source_ref})] if txt else []), None
    if "application/pdf" in mime_type or name.endswith(".pdf"):
        txt = pdf_bytes_to_text(data)
        return ([NormalizedItem(text=txt, metadata={"source_url": source_ref})] if txt else []), None
    if mime_type.startswith("text/plain") or name.endswith(".txt"):
        txt = data.decode("utf-8", errors="replace").strip()
        return ([NormalizedItem(text=txt, metadata={"source_url": source_ref})] if txt else []), None
    if mime_type.startswith("text/html") or name.endswith(".html") or name.endswith(".htm"):
        txt = html_to_text(data.decode("utf-8", errors="replace"))
        return ([NormalizedItem(text=txt, metadata={"source_url": source_ref})] if txt else []), None
    raise RuntimeError(f"Unsupported file type: {file_name}")


def _units_from_file(data: bytes, *, file_name: str, mime_type: str) -> list[dict[str, Any]]:
    source_ref = file_name
    items, _ = _normalize_file_items(data, file_name=file_name, mime_type=mime_type, source_ref=source_ref)
    units: list[dict[str, Any]] = []
    for item in items:
        locator = f"row:{item.row_index}" if item.row_index is not None else None
        units.append(
            {
                "text": item.text,
                "source_type": "web_file",
                "external_url": None,
                "external_kind": "uploaded_file",
                "external_locator": locator,
                "source_meta": {
                    "entity_hint": (item.metadata or {}).get("entity_hint"),
                    "structured_fields": (item.metadata or {}).get("structured_fields"),
                    "sheet_name": (item.metadata or {}).get("sheet_name") or (item.metadata or {}).get("table_name"),
                    "table_name": (item.metadata or {}).get("table_name"),
                    "table_index": (item.metadata or {}).get("table_index"),
                    "upload_filename": file_name,
                    "upload_mime_type": mime_type,
                },
            }
        )
    return units or _units_from_text(data.decode("utf-8", errors="replace"))


def _build_telegram_units(
    *,
    raw_text: str,
    attachment_path: str | None,
    attachment_name: str | None,
    attachment_mime_type: str | None,
    source_fetcher: MCPSourceFetcherClient | None,
<<<<<<< HEAD
) -> tuple[list[dict[str, Any]], list[str]]:
    statuses: list[str] = []
    external_units: list[dict[str, Any]] = []

    for url in extract_external_urls(raw_text):
        try:
            units, unit_statuses = _units_from_url(url, source_fetcher) if source_fetcher is not None else ([], [f"{url} -> source fetcher unavailable"])
=======
    fetch_external_links: bool = True,
) -> tuple[list[dict[str, Any]], list[str]]:
    statuses: list[str] = []
    external_units: list[dict[str, Any]] = []
    external_urls = extract_external_urls(raw_text)[:3]

    for url in external_urls if fetch_external_links else []:
        try:
            units, unit_statuses = (
                _units_from_url(url, source_fetcher, base_text=raw_text)
                if source_fetcher is not None
                else ([], [f"{url} -> source fetcher unavailable"])
            )
>>>>>>> gitlab-backend/master
        except Exception as exc:
            units, unit_statuses = [], [f"{url} -> {type(exc).__name__}: {exc}"]
        for unit in units:
            unit["source_type"] = "external_link"
<<<<<<< HEAD
=======
            meta = dict(unit.get("source_meta") or {})
            meta["telegram_external_link_enriched"] = True
            meta["telegram_message_text"] = raw_text[:4000]
            unit["source_meta"] = meta
>>>>>>> gitlab-backend/master
        external_units.extend(units)
        statuses.extend(unit_statuses)

    if external_units:
        return external_units, statuses

    path = str(attachment_path or "").strip()
    if path:
<<<<<<< HEAD
        data = Path(path).read_bytes()
        units = _units_from_file(
            data,
            file_name=(attachment_name or Path(path).name),
            mime_type=(attachment_mime_type or "application/octet-stream"),
        )
        for unit in units:
            unit["source_type"] = "telegram_attachment"
            unit["external_kind"] = str(unit.get("external_kind") or "telegram_attachment")
        return units, statuses
=======
        try:
            data = Path(path).read_bytes()
        except OSError as exc:
            # Коллектор и API часто на разных контейнерах: путь в БД есть,
            # а файла на диске API нет. Не валим весь импорт — берём текст поста.
            statuses.append(f"{path} -> attachment missing ({type(exc).__name__}: {exc})")
        else:
            units = _units_from_file(
                data,
                file_name=(attachment_name or Path(path).name),
                mime_type=(attachment_mime_type or "application/octet-stream"),
            )
            for unit in units:
                unit["source_type"] = "telegram_attachment"
                unit["external_kind"] = str(unit.get("external_kind") or "telegram_attachment")
            return units, statuses
>>>>>>> gitlab-backend/master

    split_lines = split_line_wise_bench_items(raw_text)
    if split_lines:
        return (
            [
                {
                    "text": text,
                    "source_type": "telegram_line_split",
                    "external_url": None,
                    "external_kind": None,
                    "external_locator": f"line:{line_idx}",
                    "source_meta": {"line_index": line_idx, "parsing_mode": "line_wise_bench_list"},
                }
                for line_idx, text in split_lines
            ],
            statuses,
        )

    return (
        [
            {
                "text": raw_text,
                "source_type": "telegram_message",
                "external_url": None,
                "external_kind": None,
                "external_locator": None,
                "source_meta": {},
            }
        ],
        statuses,
    )


<<<<<<< HEAD
=======
def _active_specialist_ids_for_bench_origin(engine, bench_origin: str | None) -> set[str]:
    if not bench_origin:
        return set()
    sql = text(
        """
        SELECT DISTINCT s.id::text
        FROM specialists s
        JOIN sources src ON src.entity_type = 'specialist' AND src.entity_id = s.id
        WHERE s.status = 'active'
          AND src.source_meta ->> 'bench_origin' = :bench_origin
        """
    )
    with engine.begin() as connection:
        return {str(row[0]) for row in connection.execute(sql, {"bench_origin": bench_origin}).all()}


def _hide_missing_specialists_for_bench_origin(engine, bench_origin: str | None, keep_ids: set[str]) -> int:
    if not bench_origin:
        return 0
    sql = text(
        """
        UPDATE specialists s
        SET status = 'hidden',
            updated_at = NOW()
        WHERE s.status = 'active'
          AND EXISTS (
            SELECT 1
            FROM sources src
            WHERE src.entity_type = 'specialist'
              AND src.entity_id = s.id
              AND src.source_meta ->> 'bench_origin' = :bench_origin
          )
          AND NOT (s.id::text = ANY(:keep_ids))
        """
    )
    with engine.begin() as connection:
        result = connection.execute(sql, {"bench_origin": bench_origin, "keep_ids": list(keep_ids)})
        return int(result.rowcount or 0)


>>>>>>> gitlab-backend/master
def _process_units(
    job_id: str,
    kind: ImportKind,
    *,
    engine,
    repo: Repo,
    ollama: OllamaClient,
    source_fetcher: MCPSourceFetcherClient | None = None,
    units: list[dict[str, Any]],
    forced_type: ForcedType = None,
    bench_origin: BenchOrigin = None,
    trace_context: TraceContext | None = None,
<<<<<<< HEAD
=======
    manual_run: bool = False,
    partner_company: str | None = None,
    added_by_user_id: str | None = None,
    added_by_name: str | None = None,
    rate: int | None = None,
    pipeline_stage: str | None = None,
>>>>>>> gitlab-backend/master
) -> ImportSummary:
    summary = ImportSummary()
    resume_cache: dict[str, str] = {}
    partner_names = load_partner_company_names(engine)
<<<<<<< HEAD
    own_bench_url = _resolve_own_bench_url(engine)
    synthetic_channel = trace_context.channel_id if trace_context else _synthetic_channel_id(job_id)
    base_message_id = trace_context.message_id if trace_context else 1
    chat_title = trace_context.chat_title if trace_context else "web_api"
    sender_id = trace_context.sender_id if trace_context else None
    sender_name = trace_context.sender_name if trace_context else "web_api"
    canonical_url = trace_context.message_url if trace_context else None
    manager_name = trace_context.manager_name if trace_context else "web_api"
=======
    role_entries = load_role_dictionary(engine)
    vacancy_extraction_prompt = with_strict_role_dictionary(VACANCY_EXTRACTION_PROMPT_V2, role_entries)
    specialist_extraction_prompt = with_strict_role_dictionary(SPECIALIST_EXTRACTION_PROMPT_V2, role_entries)
    own_bench_url = _resolve_own_bench_url(engine)
    synthetic_channel = trace_context.channel_id if trace_context else _synthetic_channel_id(job_id)
    base_message_id = trace_context.message_id if trace_context else 1
    is_manual_run = is_manual_run_import(job_id, manual_run=manual_run)
    funnel_partner_name = str(partner_company or "").strip() or (OUR_FUNNEL_PARTNER_NAME if is_manual_run else "")
    chat_title = funnel_partner_name or (trace_context.chat_title if trace_context else "web_api")
    sender_id = trace_context.sender_id if trace_context else None
    sender_name = (added_by_name if is_manual_run else None) or (trace_context.sender_name if trace_context else "web_api")
    canonical_url = trace_context.message_url if trace_context else None
    manager_name = (added_by_name if is_manual_run else None) or (trace_context.manager_name if trace_context else "web_api")
>>>>>>> gitlab-backend/master
    trace_source_kind = trace_context.source_kind if trace_context else None
    trace_source_sender_name = trace_context.source_sender_name if trace_context else None
    trace_message_date = trace_context.message_date if trace_context else None
    trace_edited_at = trace_context.edited_at if trace_context else None
    trace_raw_entities = trace_context.raw_entities if trace_context else None
    for unit_idx, unit in enumerate(units, start=1):
<<<<<<< HEAD
        raw_unit_text = str(unit["text"])
=======
        raw_unit_text = normalize_text_for_storage(str(unit["text"])) or ""
        if isinstance(unit.get("source_meta"), dict):
            unit["source_meta"] = normalize_payload_for_storage(unit.get("source_meta"))
>>>>>>> gitlab-backend/master
        normalized_unit_text = normalize_short_bench_line(raw_unit_text)
        pre_rule = pre_classify_bench_line(normalized_unit_text)
        partner_hit = detect_partner_company_mention(normalized_unit_text, partner_names)
        unit_entity_hint = str((unit.get("source_meta") or {}).get("entity_hint") or "").strip().upper() or None
        structured_fields = (unit.get("source_meta") or {}).get("structured_fields")
        if not isinstance(structured_fields, dict):
            structured_fields = None

        local_forced = forced_type or unit_entity_hint
<<<<<<< HEAD
        if kind == "telegram" and not local_forced and _should_force_telegram_vacancy(raw_unit_text, trace_source_kind):
=======
        if kind == "telegram" and not local_forced and trace_source_kind in ("channel", "vacancy", "telegram_message"):
>>>>>>> gitlab-backend/master
            local_forced = "VACANCY"
        pre = preprocess_for_llm(normalized_unit_text, kind=local_forced)
        clean_text = pre.text
        decision = decide_hybrid_classification(pre_rule, forced_type=local_forced)
        llm_result = None
        classifier_source = decision.source
        if decision.needs_llm:
            llm_result = (ollama.generate(CLASSIFICATION_SYSTEM_PROMPT_V2, clean_text, temperature=0.0, max_tokens=32) or "").strip().upper()
            decision = decide_hybrid_classification(pre_rule, llm_label=llm_result)
            if partner_hit and decision.kind == "OTHER" and not pre_rule.is_confident:
                decision.kind = "VACANCY"
                decision.source = "partner_bias"
        mtype = decision.kind
        classifier_source = decision.source
        if mtype == "OTHER":
            summary.skipped += 1
            continue

        source_kind = trace_source_kind or ("file" if unit.get("external_kind") == "uploaded_file" else ("file" if unit.get("external_url") else "web_api"))
        common_source_meta = {
            **source_trace_use_cases.build_source_meta(
                base_meta=unit.get("source_meta"),
                manager_name=manager_name,
                canonical_url=canonical_url,
                external_url=unit.get("external_url"),
                external_locator=unit.get("external_locator"),
                source_kind=source_kind,
                source_sender_name=trace_source_sender_name,
            ),
            "classifier_source": classifier_source,
            "pre_classifier_confidence": pre_rule.confidence,
            "normalized_text": normalized_unit_text[:2000],
            "job_id": job_id,
            "import_kind": kind,
        }
<<<<<<< HEAD
=======
        if is_manual_run:
            common_source_meta = build_manual_run_source_meta(
                common_source_meta,
                added_by_name=added_by_name or sender_name,
                added_by_user_id=added_by_user_id,
            )
>>>>>>> gitlab-backend/master
        if trace_message_date:
            common_source_meta["message_date"] = trace_message_date
        if trace_edited_at:
            common_source_meta["edited_at"] = trace_edited_at
        unit_source_type = str(unit.get("source_type") or "")
        telegram_closed = False
        telegram_close_reason = None
        if unit_source_type in {"telegram_message", "telegram_attachment", "telegram_line_split"}:
            telegram_closed, telegram_close_reason = _detect_closed_telegram_vacancy(raw_unit_text, trace_raw_entities)
        if telegram_closed:
            common_source_meta["closed_by_telegram_formatting"] = True
            common_source_meta["closure_signal"] = telegram_close_reason or "telegram_strikethrough"
        if trace_context:
            common_source_meta["raw_message_id"] = base_message_id
            common_source_meta["raw_channel_id"] = synthetic_channel
<<<<<<< HEAD

        if mtype in ("VACANCY", "VACANCY_LIST"):
            if structured_fields and unit_entity_hint == "VACANCY":
                items = [extraction_use_cases.build_structured_vacancy_item(structured_fields, raw_unit_text)]
            elif kind == "telegram" and os.getenv("TELEGRAM_FAST_PARSE", "true").strip().lower() in ("1", "true", "yes", "y", "on"):
                items = [build_fallback_vacancy_item(pre)]
            else:
                data = extraction_use_cases.safe_json_loads(
                    ollama.generate(VACANCY_EXTRACTION_PROMPT_V2, clean_text, temperature=0.0, max_tokens=1600)
                )
                items = (data or {}).get("items", [])
            if not items:
                items = [build_fallback_vacancy_item(pre)]
            for idx, item in enumerate(items, start=1):
=======
        if bench_origin:
            common_source_meta["bench_origin"] = bench_origin
            if bench_origin == "talentix":
                common_source_meta["source_display"] = common_source_meta.get("source_display") or "База кандидатов"

        if mtype in ("VACANCY", "VACANCY_LIST"):
            external_metadata = common_source_meta.get("external_metadata")
            if not isinstance(external_metadata, dict):
                external_metadata = {}
            source_link = (
                canonical_url
                or unit.get("external_url")
                or common_source_meta.get("source_url")
                or common_source_meta.get("external_url")
                or external_metadata.get("source_url")
                or external_metadata.get("external_url")
            )
            is_manual_text_vacancy = is_manual_run or (kind == "text" and local_forced == "VACANCY")
            if not str(source_link or "").strip().lower().startswith(("http://", "https://")) and not is_manual_text_vacancy:
                summary.skipped += 1
                continue
            source_identity = "|".join(
                part
                for part in (
                    str(source_link or f"manual:{job_id}:{unit_idx}").strip(),
                    str(unit.get("external_locator") or "").strip(),
                    str(unit_idx),
                )
                if part
            )
            if structured_fields and unit_entity_hint == "VACANCY":
                items = [extraction_use_cases.build_structured_vacancy_item(structured_fields, raw_unit_text, role_entries=role_entries)]
            elif _use_fast_vacancy_parse(is_manual_run=is_manual_run, kind=kind):
                items = [build_fallback_vacancy_item(pre, role_entries=role_entries)]
            else:
                data = extraction_use_cases.safe_json_loads(
                    ollama.generate(vacancy_extraction_prompt, clean_text, temperature=0.0, max_tokens=1600)
                )
                items = (data or {}).get("items", [])
            if not items:
                items = [build_fallback_vacancy_item(pre, role_entries=role_entries)]
            for idx, item in enumerate(items, start=1):
                item = extraction_use_cases.normalize_vacancy_item(item, raw_unit_text, role_entries=role_entries)
                item = normalize_payload_for_storage(item)
                if is_manual_run or funnel_partner_name:
                    item["company"] = funnel_partner_name or OUR_FUNNEL_PARTNER_NAME
                    item["client"] = item["company"]
                    item["manual_run"] = True
                    item["pipeline_stage"] = "funnel"
                else:
                    stage = str(pipeline_stage or "").strip().lower()
                    if stage == "funnel":
                        item["pipeline_stage"] = "funnel"
                    elif stage == "inbox" or kind == "telegram":
                        item["pipeline_stage"] = "inbox"
                if is_manual_run and rate is not None:
                    item["rate_min"] = int(rate)
                    item["rate_max"] = int(rate)
                item["_source_identity"] = f"{source_identity}|item:{idx}" if source_identity else f"item:{unit_idx}:{idx}"
                if trace_message_date:
                    item["published_at"] = trace_message_date
                    item["message_date"] = trace_message_date
>>>>>>> gitlab-backend/master
                if telegram_closed:
                    item["is_closed"] = True
                    item["close_reason"] = item.get("close_reason") or telegram_close_reason or "telegram_strikethrough"
                is_closed = bool(item.get("is_closed"))
<<<<<<< HEAD
                status = "closed" if is_closed else "active"
                search_text = build_search_text(item)
                embedding = _safe_embed(ollama, search_text)
                vacancy_id = repo.upsert_vacancy(item, raw_unit_text, embedding, status)
                company = str(item.get("company") or "").strip()
                if company:
=======
                close_reason = str(item.get("close_reason") or "")
                if is_closed:
                    summary.skipped += 1
                    continue
                if not is_manual_run:
                    expired, _, _ = resolve_vacancy_expiration_action(
                        created_at=None,
                        updated_at=None,
                        expires_at=None,
                        published_at=item.get("published_at") or item.get("message_date"),
                        original_text=raw_unit_text,
                        description=item.get("description"),
                    )
                    if expired:
                        summary.skipped += 1
                        continue
                status = "active"
                search_text = build_search_text(item)
                embedding = None if is_manual_run else _safe_embed(ollama, search_text)
                vacancy_id, vacancy_created = repo.upsert_vacancy(item, raw_unit_text, embedding, status)
                company = str(item.get("company") or "").strip()
                if company and not is_manual_run:
>>>>>>> gitlab-backend/master
                    upsert_partner_company_mentions(engine, {company: 1}, source_url=unit.get("external_url"))
                source_trace_use_cases.insert_source(
                    engine,
                    entity_type="vacancy",
                    entity_id=vacancy_id,
                    channel_id=synthetic_channel,
                    message_id=base_message_id,
                    chat_title=chat_title,
                    sender_id=sender_id,
                    sender_name=sender_name,
                    message_url=canonical_url,
                    raw_text=raw_unit_text,
                    idx=(unit_idx * 1000 + idx),
                    source_type=str(unit.get("source_type") or "web_api"),
                    external_url=unit.get("external_url"),
                    external_kind=unit.get("external_kind"),
                    external_locator=unit.get("external_locator"),
                    source_meta=common_source_meta,
                )
<<<<<<< HEAD
                if not is_closed:
=======
                if not is_closed and _import_matching_enabled(
                    kind,
                    forced_type=forced_type,
                    bench_origin=bench_origin,
                    manual_run=is_manual_run,
                ):
>>>>>>> gitlab-backend/master
                    hits = matching_use_cases.search_specialists(
                        engine,
                        embedding,
                        search_text,
                        20,
                        own_bench_url=own_bench_url,
                        vector_dim=768,
                        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
                    )
                    ranked_hits, _ = matching_use_cases.rank_specialist_hits(item, hits)
                    matching_use_cases.upsert_matches(engine, vacancy_id, ranked_hits)
                summary.vacancies += 1
                summary.entity_refs.append({"entity_type": "vacancy", "entity_id": vacancy_id})
<<<<<<< HEAD
=======
                if vacancy_created and kind == "telegram":
                    summary.new_vacancy_notifications.append(
                        {
                            "entity_id": vacancy_id,
                            "role": item.get("role"),
                            "grade": item.get("grade"),
                            "rate_min": item.get("rate_min"),
                            "rate_max": item.get("rate_max"),
                            "currency": item.get("currency") or "RUB",
                            "stack": item.get("stack") or [],
                            "company": item.get("company"),
                            "location": item.get("location"),
                            "chat_title": chat_title,
                            "source_name": chat_title,
                            "message_url": canonical_url,
                        }
                    )
>>>>>>> gitlab-backend/master

        if mtype in ("BENCH", "BENCH_LIST"):
            enriched_raw_unit_text = raw_unit_text
            resume_url = _extract_resume_url(structured_fields, raw_unit_text)
            resume_text = _load_external_resume_text(source_fetcher, resume_url, resume_cache)
            if resume_text:
<<<<<<< HEAD
                enriched_raw_unit_text = _compose_external_text(raw_unit_text, resume_text, resume_url, "resume", None)
            if structured_fields and unit_entity_hint == "BENCH":
                items = [extraction_use_cases.build_structured_specialist_item(structured_fields, enriched_raw_unit_text)]
            else:
                data = extraction_use_cases.safe_json_loads(
                    ollama.generate(SPECIALIST_EXTRACTION_PROMPT_V2, clean_text, temperature=0.0, max_tokens=1600)
                )
                items = (data or {}).get("items", [])
            if not items:
                items = [build_fallback_specialist_item(pre)]
            for idx, item in enumerate(items, start=1):
=======
                enriched_raw_unit_text = normalize_text_for_storage(
                    _compose_external_text(raw_unit_text, resume_text, resume_url, "resume", None)
                ) or raw_unit_text
            if structured_fields and unit_entity_hint == "BENCH":
                items = [extraction_use_cases.build_structured_specialist_item(structured_fields, enriched_raw_unit_text, role_entries=role_entries)]
            else:
                data = extraction_use_cases.safe_json_loads(
                    ollama.generate(specialist_extraction_prompt, clean_text, temperature=0.0, max_tokens=1600)
                )
                items = (data or {}).get("items", [])
            if not items:
                items = [build_fallback_specialist_item(pre, role_entries=role_entries)]
            for idx, item in enumerate(items, start=1):
                item = normalize_payload_for_storage(item)
>>>>>>> gitlab-backend/master
                is_available = resolve_specialist_is_available(item, enriched_raw_unit_text)
                item["is_available"] = is_available
                if bench_origin == "own":
                    item["is_internal"] = True
<<<<<<< HEAD
                elif bench_origin == "partner":
=======
                elif bench_origin in ("partner", "talentix"):
>>>>>>> gitlab-backend/master
                    item["is_internal"] = False
                status = "active" if is_available else "hired"
                search_text = build_search_text(item)
                embedding = _safe_embed(ollama, search_text)
<<<<<<< HEAD
                specialist_id = repo.upsert_specialist(item, enriched_raw_unit_text, embedding, status)
=======
                specialist_id = repo.upsert_specialist(
                    item,
                    enriched_raw_unit_text,
                    embedding,
                    status,
                    allow_incomplete=bench_origin in ("partner", "talentix", "own"),
                )
>>>>>>> gitlab-backend/master
                source_trace_use_cases.insert_source(
                    engine,
                    entity_type="specialist",
                    entity_id=specialist_id,
                    channel_id=synthetic_channel,
                    message_id=base_message_id,
                    chat_title=chat_title,
                    sender_id=sender_id,
                    sender_name=sender_name,
                    message_url=canonical_url,
                    raw_text=enriched_raw_unit_text,
                    idx=(unit_idx * 1000 + idx),
                    source_type=str(unit.get("source_type") or "web_api"),
                    external_url=unit.get("external_url"),
                    external_kind=unit.get("external_kind"),
                    external_locator=unit.get("external_locator"),
<<<<<<< HEAD
                    source_meta=common_source_meta,
                )
                if is_available:
=======
                    source_meta=_specialist_source_meta_with_name(common_source_meta, item),
                )
                if is_available and _import_matching_enabled(
                    kind,
                    forced_type=forced_type,
                    bench_origin=bench_origin,
                    manual_run=is_manual_run,
                ):
>>>>>>> gitlab-backend/master
                    hits = matching_use_cases.search_vacancies(
                        engine,
                        embedding,
                        search_text,
                        20,
                        vector_dim=768,
                        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
                    )
                    ranked_hits = matching_use_cases.rank_vacancy_hits(item, hits)
                    matching_use_cases.upsert_matches_reverse(engine, specialist_id, ranked_hits)
                summary.specialists += 1
                summary.entity_refs.append({"entity_type": "specialist", "entity_id": specialist_id})
    return summary


def process_text_import(
    job_id: str,
    *,
    engine,
    repo: Repo,
    ollama: OllamaClient,
    text: str,
    forced_type: ForcedType = None,
    bench_origin: BenchOrigin = None,
<<<<<<< HEAD
=======
    manual_run: bool = False,
    partner_company: str | None = None,
    added_by_user_id: str | None = None,
    added_by_name: str | None = None,
    rate: int | None = None,
>>>>>>> gitlab-backend/master
) -> ImportSummary:
    return _process_units(
        job_id,
        "text",
        engine=engine,
        repo=repo,
        ollama=ollama,
        source_fetcher=None,
<<<<<<< HEAD
        units=_units_from_text(text),
        forced_type=forced_type,
        bench_origin=bench_origin,
=======
        units=_units_from_text(text, forced_type=forced_type),
        forced_type=forced_type,
        bench_origin=bench_origin,
        manual_run=manual_run,
        partner_company=partner_company,
        added_by_user_id=added_by_user_id,
        added_by_name=added_by_name,
        rate=rate,
>>>>>>> gitlab-backend/master
    )


def process_url_import(
    job_id: str,
    *,
    engine,
    repo: Repo,
    ollama: OllamaClient,
    source_fetcher: MCPSourceFetcherClient,
    url: str,
    forced_type: ForcedType = None,
    bench_origin: BenchOrigin = None,
) -> ImportSummary:
    units, statuses = _units_from_url(url, source_fetcher)
    summary = _process_units(
        job_id,
        "url",
        engine=engine,
        repo=repo,
        ollama=ollama,
        source_fetcher=source_fetcher,
        units=units,
        forced_type=forced_type,
        bench_origin=bench_origin,
    )
    summary.errors.extend(statuses)
    return summary


def process_file_import(
    job_id: str,
    *,
    engine,
    repo: Repo,
    ollama: OllamaClient,
    file_name: str,
    mime_type: str,
    data: bytes,
    forced_type: ForcedType = None,
    bench_origin: BenchOrigin = None,
) -> ImportSummary:
<<<<<<< HEAD
    return _process_units(
=======
    before_ids = _active_specialist_ids_for_bench_origin(engine, bench_origin) if forced_type == "BENCH" and bench_origin else set()
    summary = _process_units(
>>>>>>> gitlab-backend/master
        job_id,
        "file",
        engine=engine,
        repo=repo,
        ollama=ollama,
        source_fetcher=None,
        units=_units_from_file(data, file_name=file_name, mime_type=mime_type),
        forced_type=forced_type,
        bench_origin=bench_origin,
    )
<<<<<<< HEAD
=======
    if forced_type == "BENCH" and bench_origin:
        imported_ids = {
            str(item.get("entity_id"))
            for item in summary.entity_refs
            if item.get("entity_type") == "specialist" and item.get("entity_id")
        }
        summary.new_specialists = len(imported_ids - before_ids)
        summary.changed_specialists = len(imported_ids & before_ids)
        summary.deleted_specialists = _hide_missing_specialists_for_bench_origin(engine, bench_origin, imported_ids)
        summary.hidden += summary.deleted_specialists
    return summary
>>>>>>> gitlab-backend/master


def process_telegram_import(
    job_id: str,
    *,
    engine,
    repo: Repo,
    ollama: OllamaClient,
    source_fetcher: MCPSourceFetcherClient | None,
    payload: dict[str, Any],
) -> ImportSummary:
    raw_text = str(payload.get("raw_text") or "").strip()
    attachment_path = str(payload.get("attachment_path") or "").strip() or None
    if not raw_text and not attachment_path:
        summary = ImportSummary()
        summary.skipped += 1
<<<<<<< HEAD
        summary.errors.append("Empty telegram payload: no raw_text and no attachment")
=======
>>>>>>> gitlab-backend/master
        return summary

    units, statuses = _build_telegram_units(
        raw_text=raw_text,
        attachment_path=attachment_path,
        attachment_name=(str(payload.get("attachment_name") or "").strip() or None),
        attachment_mime_type=(str(payload.get("attachment_mime_type") or "").strip() or None),
        source_fetcher=source_fetcher,
<<<<<<< HEAD
=======
        fetch_external_links=bool(payload.get("fetch_external_links", True)),
>>>>>>> gitlab-backend/master
    )
    trace_context = TraceContext(
        channel_id=int(payload.get("channel_id") or 0),
        message_id=int(payload.get("message_id") or 0),
        chat_title=(str(payload.get("chat_title") or "").strip() or None),
        sender_id=(int(payload["sender_id"]) if payload.get("sender_id") not in (None, "") else None),
        sender_name=(str(payload.get("sender_name") or "").strip() or None),
        message_url=(str(payload.get("message_url") or "").strip() or None),
        manager_name=(str(payload.get("chat_title") or payload.get("sender_name") or "telegram").strip() or "telegram"),
        source_kind=(str(payload.get("source_kind") or "telegram_message").strip() or "telegram_message"),
        source_sender_name=(str(payload.get("source_sender_name") or "").strip() or None),
        message_date=(str(payload.get("message_date") or "").strip() or None),
        edited_at=(str(payload.get("edited_at") or "").strip() or None),
        raw_entities=(payload.get("raw_entities") if isinstance(payload.get("raw_entities"), list) else None),
    )
    summary = _process_units(
        job_id,
        "telegram",
        engine=engine,
        repo=repo,
        ollama=ollama,
        source_fetcher=source_fetcher,
        units=units,
        forced_type=(str(payload.get("forced_type")) if payload.get("forced_type") else None),
        trace_context=trace_context,
<<<<<<< HEAD
=======
        pipeline_stage=(str(payload.get("pipeline_stage") or "").strip() or None),
>>>>>>> gitlab-backend/master
    )
    summary.errors.extend(statuses)
    return summary
