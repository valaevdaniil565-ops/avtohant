from __future__ import annotations

import json
<<<<<<< HEAD
import re
from datetime import datetime, timedelta, timezone
=======
import logging
import re
import time
from datetime import datetime, timezone
>>>>>>> gitlab-backend/master
from typing import Any, Optional

from sqlalchemy import text

<<<<<<< HEAD
from app.db.repo import build_search_text
from app.services.role_catalog import load_role_dictionary, map_role
from app.services.app_settings import OWN_BENCH_SOURCE_URL_KEY, get_setting
from app.use_cases import matching as matching_use_cases

VACANCY_MAX_AGE_DAYS = 14

_MOJIBAKE_RE = re.compile(r"[ÐÑ]|Р[А-яA-Za-zЁё]|С[А-яA-Za-zЁё]|вЂ|Ѓ|�")
=======
from app.db.repo import build_search_text, ensure_specialist_extra_columns, ensure_vacancy_extra_columns
from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import UNMAPPED_SPECIALIST_ROLE_LABEL, load_role_dictionary, map_role
from app.services.app_settings import OWN_BENCH_DEFAULT_URL, OWN_BENCH_SOURCE_URL_KEY, get_effective_setting, get_setting
from app.services.partner_companies import known_bench_partner_source_ids_for_name, resolve_known_bench_partner_name_by_url
from app.services.vacancy_lifecycle import (
    VACANCY_TTL_CALENDAR_DAYS,
    add_calendar_days,
    extract_vacancy_deadline,
    parse_datetime_value,
)
from app.services.text_safety import repair_mojibake_text
from app.use_cases import matching as matching_use_cases

log = logging.getLogger(__name__)
OUR_FUNNEL_PARTNER_NAME = "наша воронка"
VACANCY_PIPELINE_INBOX = "inbox"
VACANCY_PIPELINE_FUNNEL = "funnel"
_COUNT_CACHE: dict[str, tuple[float, int]] = {}
_COUNT_CACHE_TTL_SEC = 45
_RESTORE_VACANCIES_LAST_RUN = 0.0
_RESTORE_VACANCIES_INTERVAL_SEC = 60


def _cached_count(cache_key: str, loader) -> int:
    now = time.monotonic()
    cached = _COUNT_CACHE.get(cache_key)
    if cached and now - cached[0] < _COUNT_CACHE_TTL_SEC:
        return cached[1]
    value = int(loader() or 0)
    _COUNT_CACHE[cache_key] = (now, value)
    return value


def _maybe_restore_dictionary_hidden_active_vacancies(engine) -> None:
    global _RESTORE_VACANCIES_LAST_RUN
    now = time.monotonic()
    if now - _RESTORE_VACANCIES_LAST_RUN < _RESTORE_VACANCIES_INTERVAL_SEC:
        return
    _RESTORE_VACANCIES_LAST_RUN = now
    restore_dictionary_hidden_active_vacancies(engine)
>>>>>>> gitlab-backend/master


def _parse_embedding_text(value: Any) -> list[float]:
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [float(item) for item in parsed]
    except Exception:
        pass
    return []


def _parse_json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    raw = str(value or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


<<<<<<< HEAD
=======
def _is_our_funnel_vacancy(item: dict[str, Any] | None) -> bool:
    payload = item if isinstance(item, dict) else {}
    source_meta = payload.get("source_meta")
    if not isinstance(source_meta, dict):
        source_meta = _parse_json_object(source_meta)
    if payload.get("manual_run") or source_meta.get("manual_run"):
        return True
    names = [
        source_meta.get("partner_company"),
        source_meta.get("partner_name"),
        payload.get("partner_company"),
        payload.get("partner_name"),
        payload.get("company"),
        payload.get("client"),
        payload.get("chat_title"),
        payload.get("channel_title"),
    ]
    return any(str(name or "").strip().casefold() == OUR_FUNNEL_PARTNER_NAME for name in names)


>>>>>>> gitlab-backend/master
def _parse_json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        return []
    return parsed if isinstance(parsed, list) else []


<<<<<<< HEAD
def _parse_datetime_value(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    raw = str(value or "").strip()
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _is_recent_vacancy(item: dict[str, Any], *, max_age_days: int = VACANCY_MAX_AGE_DAYS) -> bool:
    activity_at = (
        _parse_datetime_value(item.get("published_at"))
        or _parse_datetime_value(item.get("created_at"))
        or _parse_datetime_value(item.get("updated_at"))
    )
    if activity_at is None:
        return True
    now = datetime.now(activity_at.tzinfo or timezone.utc)
    return activity_at >= now - timedelta(days=max_age_days)


def _looks_broken_text(value: Any) -> bool:
    text = str(value or "").strip()
    if not text:
        return False
    return bool(_MOJIBAKE_RE.search(text))


def _repair_text_value(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""

    candidates = [text]
    for encoding in ("cp1251", "latin1"):
        try:
            repaired = text.encode(encoding, errors="ignore").decode("utf-8", errors="ignore").strip()
        except Exception:
            repaired = ""
        if repaired:
            candidates.append(repaired)

    def _score(candidate: str) -> tuple[int, int, int]:
        cyr = len(re.findall(r"[А-Яа-яЁё]", candidate))
        lat = len(re.findall(r"[A-Za-z]", candidate))
        penalty = 1000 if _looks_broken_text(candidate) else 0
        return (cyr + lat - penalty, cyr, lat)

    best = max(candidates, key=_score)
    if _looks_broken_text(best):
        return ""
    return best


def _clean_text(value: Any, fallback: str = "") -> str:
    cleaned = _repair_text_value(value)
=======
def _clean_text(value: Any, fallback: str = "") -> str:
    # audit/PRIORITY.md, С11 -- this used to have its own mojibake-repair
    # copy that returned "" (blanked the field) when repair didn't help,
    # unlike backend/app/api/serializers.py's copy (used by most other
    # endpoints), which falls back to the original text -- real data loss
    # on screen for the same underlying bad text, just because it happened
    # to render through this call path. Now delegates to the one shared,
    # safe implementation.
    cleaned = repair_mojibake_text(value)
>>>>>>> gitlab-backend/master
    return cleaned or fallback


def _clean_list(values: Any) -> list[str]:
    raw_values = values if isinstance(values, list) else [values]
    cleaned: list[str] = []
    for value in raw_values:
        text = _clean_text(value)
        if text:
            cleaned.append(text)
    return cleaned


def _parse_stack_values(value: Any) -> list[str]:
    if isinstance(value, list):
        return _clean_list(value)
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        parsed = None
    if isinstance(parsed, list):
        return _clean_list(parsed)
    return _clean_list([part.strip() for part in re.split(r"[\n,;/|]+", raw) if str(part or "").strip()])


def _sanitize_role_text(value: Any) -> str:
    text_value = _clean_text(value)
    if not text_value:
        return ""
    first_line = text_value.splitlines()[0].strip()
    lowered = first_line.lower()
    if lowered.startswith(("external source kind:", "external source url:", "row:", "entity type hint:", "cv:", "resume:")):
        return ""
    markers = [
        "требования:",
        "обязанности:",
        "ставка:",
        "грейд:",
        "локация:",
        "клиент:",
        "проект:",
        "условия:",
        "формат:",
    ]
    markers.extend(
        [
            "требования:",
            "обязанности:",
            "ставка:",
            "грейд:",
            "локация:",
            "клиент:",
            "проект:",
            "условия:",
            "формат:",
        ]
    )
    cut_positions = [lowered.find(marker) for marker in markers if lowered.find(marker) > 0]
    if cut_positions:
        first_line = first_line[: min(cut_positions)].strip(" -:|")
    first_line = re.sub(r"(?i)^\s*id\s*[:#-]?\s*\d+\s*", "", first_line).strip()
    first_line = re.sub(r"\s{2,}", " ", first_line)
<<<<<<< HEAD
=======
    first_line = first_line.rstrip(" \t:;,.-")
    if re.fullmatch(r"\d+(?:[.,]\d+)?", first_line):
        return ""
    if re.fullmatch(r"(?i)\d+(?:[.,]\d+)?\s*(?:лет|года|год|мес(?:яц(?:а|ев)?)?|years?|yrs?|months?)", first_line):
        return ""
    compact = re.sub(r"\s+", "", first_line.casefold())
    if len(compact) <= 2 and compact not in {"qa", "aqa", "pm", "po", "ba", "sa", "ca", "са", "1c", "1с", "hr", "ui", "ux", "ml", "sre"}:
        return ""
>>>>>>> gitlab-backend/master
    if len(first_line) <= 1:
        return ""
    return first_line[:160].strip()


<<<<<<< HEAD
def _extract_labeled_value(text_value: Any, labels: list[str]) -> str:
    raw = _clean_text(text_value)
    if not raw:
        return ""
    pattern = re.compile(rf"(?im)^(?:{'|'.join(re.escape(label) for label in labels)})\s*:\s*(.+?)\s*$")
    match = pattern.search(raw)
    if not match:
        return ""
    return _clean_text(match.group(1))
=======
_GRADE_IN_TEXT_RE = re.compile(
    r"(?i)(?<![A-Za-zА-Яа-яЁё])("
    r"junior\+|junior|middle\+|middle-|middle|senior\+|senior-|senior|lead|"
    r"джун(?:иор)?\+?|мидл\+?|сеньор\+?|тимлид|техлид"
    r")(?![A-Za-zА-Яа-яЁё])"
)


def _extract_grade_value(*values: Any) -> str | None:
    for value in values:
        mapped = normalize_grade(value)
        if mapped:
            return mapped
    for value in values:
        text = _clean_text(value)
        if not text:
            continue
        match = _GRADE_IN_TEXT_RE.search(text)
        if match:
            mapped = normalize_grade(match.group(1))
            if mapped:
                return mapped
    return None


def _extract_labeled_value(text_value: Any, labels: list[str]) -> str:
    raw = _clean_text(text_value)
    if not raw or not labels:
        return ""
    label_re = "|".join(re.escape(label) for label in labels)
    line_pattern = re.compile(rf"(?im)^\s*(?:{label_re})\s*[:\-–—]\s*(.+?)\s*$")
    match = line_pattern.search(raw)
    if match:
        return _strip_labeled_field_value(match.group(1))
    inline_pattern = re.compile(
        rf"(?i)(?:^|[|\n;]|\s{{2,}})\s*(?:{label_re})\s*[:\-–—]\s*([^\n\r;|]{{1,160}})"
    )
    match = inline_pattern.search(raw)
    if match:
        return _strip_labeled_field_value(match.group(1))
    return ""


def _strip_labeled_field_value(value: Any) -> str:
    text = str(value or "")
    text = re.split(
        r"\s{2,}|\s*[;|]\s*|(?=\s+(?:Имя|ФИО|Грейд|Ставка|Роль|Стек|Локация|Name|Grade|Rate|Role|Stack|Location)\s*[:\-–—])",
        text,
        maxsplit=1,
    )[0]
    return _clean_text(text.strip(" \t\r\n-:;,"))
>>>>>>> gitlab-backend/master


def _source_meta_views(source_meta: dict[str, Any]) -> list[dict[str, Any]]:
    views: list[dict[str, Any]] = [source_meta]
    nested_meta = source_meta.get("external_metadata") or {}
    if isinstance(nested_meta, dict):
        views.append(nested_meta)
        nested_structured = nested_meta.get("structured_fields") or {}
        nested_row_map = nested_meta.get("row_map") or {}
        if isinstance(nested_structured, dict):
            views.append(nested_structured)
        if isinstance(nested_row_map, dict):
            views.append(nested_row_map)
    structured = source_meta.get("structured_fields") or {}
    row_map = source_meta.get("row_map") or {}
    if isinstance(structured, dict):
        views.append(structured)
    if isinstance(row_map, dict):
        views.append(row_map)
    return views


<<<<<<< HEAD
def _format_rate_value(rate_min: Any, rate_max: Any, currency: Any) -> str | None:
    cur = _clean_text(currency, "RUB")
    if rate_min and rate_max:
        return f"{rate_min}–{rate_max} {cur}".strip()
    if rate_max:
        return f"до {rate_max} {cur}".strip()
    if rate_min:
        return f"от {rate_min} {cur}".strip()
    return None


def _map_entity_role(engine, row: dict[str, Any]) -> dict[str, Any]:
=======
def _normalize_meta_header_name(value: Any) -> str:
    return re.sub(r"[^a-z\u0430-\u044f\u04510-9]+", " ", str(value or "").strip().lower()).strip()


def _meta_header_value(view: dict[str, Any], *headers: str) -> str:
    if not isinstance(view, dict):
        return ""
    normalized_headers = {_normalize_meta_header_name(header) for header in headers if header}
    for key in headers:
        if key in view:
            cleaned = _clean_text(view.get(key))
            if cleaned:
                return cleaned
    for key, value in view.items():
        normalized_key = _normalize_meta_header_name(key)
        compact_key = normalized_key.replace(" ", "")
        for normalized_header in normalized_headers:
            compact_header = normalized_header.replace(" ", "")
            if normalized_key == normalized_header or compact_key == compact_header:
                cleaned = _clean_text(value)
                if cleaned:
                    return cleaned
            if len(normalized_header) >= 3 and (normalized_header in normalized_key or compact_header in compact_key):
                cleaned = _clean_text(value)
                if cleaned:
                    return cleaned
    return ""


def _format_rate_value(rate_min: Any, rate_max: Any, currency: Any) -> str | None:
    cur = _clean_text(currency, "RUB")
    if rate_max:
        return f"{rate_max} {cur}".strip()
    if rate_min:
        return f"{rate_min} {cur}".strip()
    return None


def _table_rate_number(*values: Any) -> int | None:
    for value in values:
        raw = str(value or "").strip()
        if not raw:
            continue
        digits = re.sub(r"[^\d]", "", raw.replace(" ", "").split("-")[0].split("–")[0])
        if not digits:
            continue
        try:
            number = int(digits)
        except ValueError:
            continue
        if 100 <= number <= 10_000_000:
            return number
    return None


def _source_role_hint_for_display(*values: Any) -> str:
    invalid = {
        "",
        "-",
        ".",
        "/",
        "\\",
        "s",
        "unknown",
        "none",
        "null",
        "n/a",
        "—",
        "нет информации в посте",
    }
    for value in values:
        candidates = value if isinstance(value, list) else [value]
        for candidate in candidates:
            role = _sanitize_role_text(candidate)
            normalized = _normalize_noise_text(role)
            if not role or normalized in invalid:
                continue
            if re.fullmatch(r"\d+(?:[.,]\d+)?", normalized):
                continue
            if normalize_grade(role):
                continue
            if re.search(r"https?://", role, flags=re.IGNORECASE):
                continue
            return role
    return ""


def _map_entity_role(engine, row: dict[str, Any], role_entries: list[dict[str, Any]] | None = None, *, light: bool = False) -> dict[str, Any]:
>>>>>>> gitlab-backend/master
    source_meta = _parse_json_object(row.get("source_meta"))
    meta_views = _source_meta_views(source_meta)
    row_map = source_meta.get("row_map") or {}
    if not isinstance(row_map, dict):
        row_map = {}
    structured = source_meta.get("structured_fields") or {}
    if not isinstance(structured, dict):
        structured = {}
<<<<<<< HEAD
    stack_values = _parse_json_list(row.get("stack")) or _parse_stack_values(structured.get("stack")) or _parse_stack_values(row_map.get("stack")) or _parse_stack_values(structured.get("tech_stack")) or _parse_stack_values(row_map.get("tech_stack")) or _parse_stack_values(structured.get("skills")) or _parse_stack_values(row_map.get("skills")) or []
    original_text = _clean_text(row.get("original_text"))
    extracted_role = _extract_labeled_value(original_text, ["Роль", "Role"])
    extracted_location = _extract_labeled_value(original_text, ["Локация", "Location", "Город", "City"])
    extracted_grade = _extract_labeled_value(original_text, ["Грейд", "Grade", "Уровень", "Level"])
    extracted_stack_values = _parse_stack_values(_extract_labeled_value(original_text, ["Стек", "Stack", "Технологии", "Skills"]))
=======
    row_role_hint = _meta_header_value(
        row_map,
        "role",
        "specialization",
        "position",
        "\u0420\u043e\u043b\u044c",
        "\u0414\u043e\u043b\u0436\u043d\u043e\u0441\u0442\u044c",
        "\u041f\u043e\u0437\u0438\u0446\u0438\u044f",
        "\u0421\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0437\u0430\u0446\u0438\u044f",
    )
    row_stack_hint = _meta_header_value(
        row_map,
        "stack",
        "tech_stack",
        "skills",
        "\u0421\u0442\u0435\u043a",
        "\u041e\u0441\u043d\u043e\u0432\u043d\u043e\u0439 \u0441\u0442\u0435\u043a",
        "\u041d\u0430\u0432\u044b\u043a\u0438",
    )
    row_grade_hint = _meta_header_value(row_map, "grade", "level", "seniority", "\u0413\u0440\u0435\u0439\u0434", "\u0423\u0440\u043e\u0432\u0435\u043d\u044c")
    row_location_hint = _meta_header_value(row_map, "location", "city", "region", "\u041b\u043e\u043a\u0430\u0446\u0438\u044f", "\u0413\u043e\u0440\u043e\u0434")
    stack_values = _parse_json_list(row.get("stack")) or _parse_stack_values(structured.get("stack")) or _parse_stack_values(row_map.get("stack")) or _parse_stack_values(row_stack_hint) or _parse_stack_values(structured.get("tech_stack")) or _parse_stack_values(row_map.get("tech_stack")) or _parse_stack_values(structured.get("skills")) or _parse_stack_values(row_map.get("skills")) or []
    original_text = _clean_text(row.get("original_text"))
    extracted_role = _extract_labeled_value(original_text, ["Специализация", "Specialization", "Роль", "Role", "Позиция", "Position"])
    extracted_location = _extract_labeled_value(original_text, ["Локация", "Location", "Город", "City"])
    extracted_grade = _extract_labeled_value(original_text, ["Грейд", "Grade", "Уровень", "Level"])
    extracted_rate = _extract_labeled_value(original_text, ["Ставка", "Rate", "Salary", "Зарплата", "Рейт"])
    extracted_stack_values = _parse_stack_values(_extract_labeled_value(original_text, ["Стек", "Stack", "Технологии", "Skills"]))
    source_role_hint = _source_role_hint_for_display(
        structured.get("role"),
        row_map.get("role"),
        row_role_hint,
        structured.get("specialization"),
        row_map.get("specialization"),
        structured.get("stack"),
        row_map.get("stack"),
        row_stack_hint,
        structured.get("tech_stack"),
        row_map.get("tech_stack"),
    )
    partner_company = (
        _clean_text(source_meta.get("partner_company"))
        or _clean_text(source_meta.get("partner_name"))
        or _clean_text(source_meta.get("partner"))
        or _clean_text(source_meta.get("company_name"))
        or _clean_text(source_meta.get("company"))
        or _clean_text(row.get("company"))
        or _clean_text(row.get("channel_title"))
        or _clean_text(row.get("chat_title"))
        or resolve_known_bench_partner_name_by_url(_clean_text(row.get("source_url")))
        or resolve_known_bench_partner_name_by_url(_clean_text(row.get("source_display")))
    )
    if _is_our_funnel_vacancy({**row, "source_meta": source_meta, "partner_company": partner_company}):
        partner_company = OUR_FUNNEL_PARTNER_NAME
    is_vacancy = "company" in row or "is_strategic" in row or "close_reason" in row or "closed_at" in row
    deadline_at = None
    if is_vacancy:
        published_at = (
            parse_datetime_value(row.get("published_at"))
            or parse_datetime_value(source_meta.get("message_date"))
            or parse_datetime_value(source_meta.get("published_at"))
            or parse_datetime_value(source_meta.get("posted_at"))
        )
        deadline_at = extract_vacancy_deadline(
            row.get("original_text"),
            row.get("description"),
            source_meta.get("deadline"),
            source_meta.get("expires_at"),
            structured.get("deadline"),
            structured.get("expires_at"),
            row_map.get("deadline"),
            row_map.get("expires_at"),
            now=published_at,
        )
        if deadline_at is None:
            ttl_anchor = published_at or parse_datetime_value(row.get("created_at"))
            if ttl_anchor is not None:
                deadline_at = add_calendar_days(ttl_anchor, days=VACANCY_TTL_CALENDAR_DAYS)

    stored_role_hint = _source_role_hint_for_display(
        row.get("role"),
        row.get("canonical_role"),
        extracted_role,
    )
    metadata_role_hint = _source_role_hint_for_display(
        source_role_hint,
        structured.get("role"),
        row_map.get("role"),
        row_role_hint,
        structured.get("specialization"),
        row_map.get("specialization"),
        row_stack_hint,
        next((view.get("role") for view in meta_views if isinstance(view, dict) and view.get("role")), ""),
    )
>>>>>>> gitlab-backend/master

    row = {
        **row,
        "source_meta": source_meta,
        "stack": _clean_list(stack_values) or extracted_stack_values,
<<<<<<< HEAD
        "role": _sanitize_role_text(row.get("role"))
        or _sanitize_role_text(row.get("canonical_role"))
        or _sanitize_role_text(extracted_role)
        or _sanitize_role_text(structured.get("role"))
        or _sanitize_role_text(row_map.get("role"))
        or _sanitize_role_text(structured.get("specialization"))
        or _sanitize_role_text(row_map.get("specialization"))
        or _sanitize_role_text(next((view.get("role") for view in meta_views if isinstance(view, dict) and view.get("role")), ""))
        or _clean_text(row.get("role")),
        "company": _clean_text(row.get("company")),
        "location": _clean_text(row.get("location")) or extracted_location or _clean_text(structured.get("location")) or _clean_text(row_map.get("location")) or _clean_text(next((view.get("location") for view in meta_views if isinstance(view, dict) and view.get("location")), "")),
        "grade": _clean_text(row.get("grade")) or extracted_grade or _clean_text(structured.get("grade")) or _clean_text(row_map.get("grade")) or _clean_text(next((view.get("grade") for view in meta_views if isinstance(view, dict) and view.get("grade")), "")),
        "description": _clean_text(row.get("description")) or _clean_text(structured.get("description")) or _clean_text(row_map.get("description")) or _clean_text(next((view.get("description") for view in meta_views if isinstance(view, dict) and view.get("description")), "")),
        "original_text": original_text,
        "chat_title": _clean_text(row.get("chat_title")),
        "sender_name": _clean_text(row.get("sender_name")),
        "source_display": _clean_text(row.get("source_display")) or _clean_text(source_meta.get("source_display")),
    }
    if not row["role"] and row["stack"]:
        row["role"] = _sanitize_role_text(row["stack"][0])
    mapped = map_role(
        load_role_dictionary(engine),
=======
        "role": stored_role_hint or metadata_role_hint,
        "company": _clean_text(row.get("company")),
        "location": _clean_text(row.get("location")) or extracted_location or _clean_text(structured.get("location")) or _clean_text(row_map.get("location")) or row_location_hint or _clean_text(next((view.get("location") for view in meta_views if isinstance(view, dict) and view.get("location")), "")),
        "grade": _extract_grade_value(
            row.get("grade"),
            extracted_grade,
            structured.get("grade"),
            row_map.get("grade"),
            row_grade_hint,
            next((view.get("grade") for view in meta_views if isinstance(view, dict) and view.get("grade")), ""),
            original_text,
            row.get("description"),
        ),
        "description": _clean_text(row.get("description")) or _clean_text(structured.get("description")) or _clean_text(row_map.get("description")) or _clean_text(next((view.get("description") for view in meta_views if isinstance(view, dict) and view.get("description")), "")),
        "original_text": original_text,
        "chat_title": _clean_text(row.get("channel_title")) or _clean_text(row.get("chat_title")),
        "channel_title": _clean_text(row.get("channel_title")),
        "channel_username": _clean_text(row.get("channel_username")),
        "sender_name": _clean_text(row.get("sender_name")),
        "partner_company": partner_company,
        "partner_name": partner_company,
        "deadline_at": deadline_at,
        "added_by_name": _clean_text(source_meta.get("added_by_name")) or (_clean_text(row.get("sender_name")) if source_meta.get("manual_run") else ""),
        "added_by_user_id": _clean_text(source_meta.get("added_by_user_id")),
        "added_at": source_meta.get("added_at") or (row.get("created_at") if source_meta.get("manual_run") else None),
        "manual_run": bool(source_meta.get("manual_run")),
        "source_url": _public_telegram_url(_clean_text(row.get("source_url"))),
        "source_display": _public_telegram_url(_clean_text(row.get("source_display")) or _clean_text(source_meta.get("source_display"))),
    }
    if not row["role"] and row["stack"]:
        row["role"] = _sanitize_role_text(row["stack"][0])
    table_rate = _table_rate_number(
        row.get("rate_max"),
        row.get("rate_min"),
        structured.get("rate_max"),
        structured.get("rate_min"),
        structured.get("rate"),
        row_map.get("rate"),
        row_map.get("rate_max"),
        _meta_header_value(row_map, "rate", "ставка", "рейт", "salary", "зарплата"),
        extracted_rate,
    )
    if table_rate and not row.get("rate_min") and not row.get("rate_max"):
        row["rate_max"] = table_rate
    if light and not is_vacancy:
        is_own_bench = bool(row.get("is_own_bench_source") or row.get("is_internal"))
        kept_role = (
            (metadata_role_hint or extracted_role or stored_role_hint or _clean_text(row.get("role")))
            if is_own_bench
            else (stored_role_hint or metadata_role_hint or _clean_text(row.get("role")))
        )
        row["role"] = kept_role or row.get("role") or "Unknown"
        row["canonical_role"] = kept_role or None
        row["role_mapped"] = bool(is_own_bench and kept_role)
        row["name"] = _specialist_display_name(row)
        if is_own_bench:
            row["is_own_bench_source"] = True
            source_meta = dict(row.get("source_meta") or {})
            source_meta["bench_origin"] = "own"
            source_meta["partner_company"] = "Наш бенч"
            source_meta["partner_name"] = "Наш бенч"
            source_meta["company_name"] = "Наш бенч"
            source_meta["company"] = "Наш бенч"
            source_url = (
                _clean_text(row.get("source_url"))
                or _clean_text(source_meta.get("external_url"))
                or _clean_text(source_meta.get("source_url"))
                or _clean_text(source_meta.get("partner_source_url"))
            )
            if source_url:
                source_meta.setdefault("external_url", source_url)
                source_meta.setdefault("source_url", source_url)
                source_meta.setdefault("partner_source_url", source_url)
            row["source_meta"] = source_meta
            row["partner_company"] = "Наш бенч"
            row["partner_name"] = "Наш бенч"
        return row
    mapped = map_role(
        role_entries if role_entries is not None else load_role_dictionary(engine),
>>>>>>> gitlab-backend/master
        role=row.get("role"),
        description=row.get("description") or row.get("original_text"),
        stack=row.get("stack") or [],
    )
<<<<<<< HEAD
    return {**row, **mapped}


def _looks_like_noise_vacancy(row: dict[str, Any]) -> bool:
    text_value = _normalize_noise_text(
        " ".join(
            part for part in [
                str(row.get("role") or ""),
                str(row.get("description") or ""),
                str(row.get("original_text") or ""),
            ] if part
        )
    )
    if not text_value:
        return True
    noise_markers = [
        "всем спасибо",
        "позиция закрыта",
        "набор на стопе",
        "продолжаем поиск кандидатов",
        "ищем еще",
        "еще +1 резюме нужно",
        "еще 1 резюме нужно",
    ]
    noise_markers.extend(
        [
            "всем спасибо",
            "позиция закрыта",
            "вакансия закрыта",
            "набор на стопе",
            "продолжаем поиск кандидатов",
            "ищем еще",
            "еще +1 резюме нужно",
            "еще 1 резюме нужно",
        ]
    )
    if any(marker in text_value for marker in noise_markers):
        return True
    return False


def _normalize_noise_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


_NOISE_VACANCY_MARKERS = [
    "\u0432\u0441\u0435\u043c \u0441\u043f\u0430\u0441\u0438\u0431\u043e",
    "\u043f\u043e\u0437\u0438\u0446\u0438\u044f \u0437\u0430\u043a\u0440\u044b\u0442\u0430",
    "\u0432\u0430\u043a\u0430\u043d\u0441\u0438\u044f \u0437\u0430\u043a\u0440\u044b\u0442\u0430",
    "\u043f\u043e\u0438\u0441\u043a \u0437\u0430\u043a\u0440\u044b\u0442",
    "\u043d\u0430\u0431\u043e\u0440 \u043d\u0430 \u0441\u0442\u043e\u043f\u0435",
    "\u043f\u0440\u043e\u0434\u043e\u043b\u0436\u0430\u0435\u043c \u043f\u043e\u0438\u0441\u043a \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
    "\u0438\u0449\u0435\u043c \u0435\u0449\u0435",
    "\u0435\u0449\u0435 +1 \u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u0435\u0449\u0435 1 \u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u043a\u043e\u0440\u0440\u0435\u043a\u0442\u0438\u0440\u043e\u0432\u043a\u0430 \u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d\u0438\u0439",
    "\u0434\u043e\u043f\u043e\u043b\u043d\u0438\u043b\u0438 \u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d\u0438\u044f",
    "\u0437\u0430\u043f\u0440\u043e\u0441 \u0441\u043d\u043e\u0432\u0430 \u0430\u043a\u0442\u0443\u0430\u043b\u0435\u043d",
    "\u0433\u043e\u0440\u044f\u0449\u0438\u0439 \u0437\u0430\u043f\u0440\u043e\u0441",
    "\u0432\u043e\u0437\u044c\u043c\u0443 \u043d\u0430 \u0440\u0430\u0441\u0441\u043c\u043e\u0442\u0440\u0435\u043d\u0438\u0435 \u0435\u0449\u0435",
    "\u043d\u043e\u0432\u044b\u0445 \u043d\u0435 \u0440\u0430\u0441\u0441\u043c\u0430\u0442\u0440\u0438\u0432\u0430\u0435\u043c",
    "\u0432\u0435\u0440\u043d\u0435\u043c\u0441\u044f \u0441 \u043e\u0441",
    "\u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u0436\u0434\u0443 \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
    "\u0440\u0435\u0437\u044e\u043c\u0435 \u0432\u043e\u0437\u044c\u043c\u0443",
    "\u0432\u0441\u0435\u043c \u043e\u0442\u043b\u0438\u0447\u043d\u043e\u0439 \u043d\u0435\u0434\u0435\u043b\u0438",
    "\u0434\u0435\u0440\u0436\u0438\u0442\u0435 \u0437\u0430\u0440\u044f\u0434",
    "\u043e\u0431\u043d\u043e\u0432\u0438\u043b\u0438 \u0441\u0442\u0430\u0432\u043a\u0443",
    "\u0430\u043a\u0442\u0438\u0432\u043d\u043e \u043f\u0440\u043e\u0434\u043e\u043b\u0436\u0430\u0435\u043c \u0440\u0430\u0441\u0441\u043c\u0430\u0442\u0440\u0438\u0432\u0430\u0442\u044c \u0441\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0441\u0442\u043e\u0432",
    "\u0431\u044b\u0441\u0442\u0440\u043e\u0435 \u0440\u0430\u0441\u0441\u043c\u043e\u0442\u0440\u0435\u043d\u0438\u0435 \u0438 \u0432\u044b\u0445\u043e\u0434 asap",
    "\u043e\u0431\u0440\u0430\u0442\u0438\u0442\u0435 \u0432\u043d\u0438\u043c\u0430\u043d\u0438\u0435 \u043d\u0430 \u0437\u0430\u043f\u0440\u043e\u0441",
]

_NOISE_VACANCY_TITLES = {
    "\u0438 \u0442\u0443\u0442",
    "\u0442\u0443\u0442 \u0442\u043e\u0436\u0435",
    "\u0436\u0434\u0443 \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
    "\u043a\u043e\u043b\u043b\u0435\u0433\u0438",
}


def _format_rate_value(rate_min: Any, rate_max: Any, currency: Any) -> str | None:
    cur = _clean_text(currency, "RUB")
    if rate_min and rate_max:
        return f"{rate_min}-{rate_max} {cur}".strip()
    if rate_max:
        return f"до {rate_max} {cur}".strip()
    if rate_min:
        return f"от {rate_min} {cur}".strip()
    return None
=======
    result = {**row, **mapped}
    if mapped.get("role_mapped") and str(mapped.get("canonical_role") or "").strip():
        result["role"] = str(mapped["canonical_role"]).strip()
        result["canonical_role"] = result["role"]
    elif _is_our_funnel_vacancy(result):
        kept_role = stored_role_hint or metadata_role_hint or _clean_text(row.get("role")) or "Вакансия"
        result["role"] = kept_role
        result["canonical_role"] = kept_role
        result["role_mapped"] = False
        result["company"] = OUR_FUNNEL_PARTNER_NAME
        result["partner_company"] = OUR_FUNNEL_PARTNER_NAME
        result["partner_name"] = OUR_FUNNEL_PARTNER_NAME
    elif not is_vacancy:
        kept_role = stored_role_hint or metadata_role_hint or _clean_text(row.get("role"))
        result["role"] = kept_role or result.get("role") or "Unknown"
        result["canonical_role"] = kept_role or None
        result["role_mapped"] = False
        result["name"] = _specialist_display_name(result)
    else:
        kept_role = stored_role_hint or metadata_role_hint or extracted_role or _clean_text(row.get("role")) or "Вакансия"
        if _normalize_noise_text(kept_role) in _INVALID_SPECIALIST_ROLE_VALUES or kept_role.lower() in {"unknown", "none"}:
            kept_role = extracted_role or "Вакансия"
        result["role"] = kept_role
        result["canonical_role"] = None
        result["role_mapped"] = False
    if not is_vacancy and not result.get("name"):
        result["name"] = _specialist_display_name(result)
    if is_vacancy:
        result["title"] = _vacancy_display_title(result)
    return result


_INVALID_SPECIALIST_ROLE_VALUES = {
    "",
    "-",
    ".",
    "/",
    "\\",
    "s",
    "1",
    "unknown",
    "none",
    "null",
    "n/a",
    "—",
    "нет информации в посте",
}


def _normalize_specialist_role_for_display(item: dict[str, Any]) -> dict[str, Any] | None:
    display_name = _specialist_display_name(item) or _clean_text(item.get("name"))
    canonical_role = _clean_text(item.get("canonical_role"))
    table_role = _clean_text(item.get("role"))
    sheet_role = _extract_labeled_value(
        item.get("original_text"),
        ["Специализация", "Specialization", "Роль", "Role"],
    )
    if item.get("is_own_bench_source") or item.get("is_internal"):
        role = sheet_role or table_role or canonical_role
        if role and _normalize_noise_text(role) not in _INVALID_SPECIALIST_ROLE_VALUES:
            return {
                **item,
                "name": display_name,
                "role": role,
                "canonical_role": canonical_role or role,
                "role_mapped": True,
                "grade": _extract_grade_value(
                    item.get("grade"),
                    _extract_labeled_value(item.get("original_text"), ["Грейд", "Grade", "Уровень", "Level"]),
                    item.get("original_text"),
                    item.get("description"),
                ),
            }
    normalized_canonical = _normalize_noise_text(canonical_role)
    if item.get("role_mapped") and canonical_role and normalized_canonical not in _INVALID_SPECIALIST_ROLE_VALUES:
        role = canonical_role
    else:
        role = UNMAPPED_SPECIALIST_ROLE_LABEL
    return {
        **item,
        "name": display_name,
        "role": role,
        "canonical_role": canonical_role or None,
        "role_mapped": bool(item.get("role_mapped") and role != UNMAPPED_SPECIALIST_ROLE_LABEL),
        "grade": _extract_grade_value(
            item.get("grade"),
            _extract_labeled_value(item.get("original_text"), ["Грейд", "Grade", "Уровень", "Level"]),
            item.get("original_text"),
            item.get("description"),
        ),
    }


def _normalize_vacancy_role_for_display(item: dict[str, Any]) -> dict[str, Any] | None:
    if _looks_like_noise_vacancy(item) and not _is_our_funnel_vacancy(item):
        return None
    canonical_role = _clean_text(item.get("canonical_role"))
    table_role = _clean_text(item.get("role"))
    normalized_role = _normalize_noise_text(canonical_role)
    if item.get("role_mapped") and canonical_role and normalized_role not in _INVALID_SPECIALIST_ROLE_VALUES:
        kept_role = canonical_role
    else:
        kept_role = canonical_role or table_role or "Вакансия"
        if _normalize_noise_text(kept_role) in _INVALID_SPECIALIST_ROLE_VALUES or kept_role.lower() == "unknown":
            kept_role = "Вакансия"
    if _is_our_funnel_vacancy(item):
        return {
            **item,
            "role": kept_role,
            "canonical_role": canonical_role or kept_role,
            "company": OUR_FUNNEL_PARTNER_NAME,
            "partner_company": OUR_FUNNEL_PARTNER_NAME,
            "partner_name": OUR_FUNNEL_PARTNER_NAME,
        }
    return {
        **item,
        "role": kept_role,
        "canonical_role": canonical_role or kept_role,
    }


def _vacancy_dictionary_action(item: dict[str, Any], mapping: dict[str, Any] | None = None) -> str:
    mapped = mapping if isinstance(mapping, dict) else {}
    canonical = str(mapped.get("canonical_role") or "").strip()
    is_mapped = bool(mapped.get("role_mapped") and canonical and mapped.get("specialty_number"))
    if _is_our_funnel_vacancy(item):
        if is_mapped and (
            str(item.get("role") or "").strip() != canonical
            or item.get("specialty_number") != mapped.get("specialty_number")
        ):
            return "remap"
        return "keep"
    if _looks_like_noise_vacancy(item):
        return "hide"
    if not is_mapped:
        return "keep"
    if str(item.get("role") or "").strip() != canonical or item.get("specialty_number") != mapped.get("specialty_number"):
        return "remap"
    return "keep"


def restore_dictionary_hidden_active_vacancies(engine) -> int:
    """Bring back vacancies hidden only for missing dictionary role while TTL is still open."""
    ensure_vacancy_extra_columns(engine)
    with engine.begin() as connection:
        result = connection.execute(
            text(
                f"""
                UPDATE vacancies
                SET status = 'active',
                    close_reason = NULL,
                    updated_at = NOW()
                WHERE status = 'hidden'
                  AND close_reason = 'invalid_vacancy:role_not_in_dictionary'
                  AND COALESCE(expires_at, created_at + INTERVAL '{VACANCY_TTL_CALENDAR_DAYS} days') > NOW()
                """
            )
        )
    return int(result.rowcount or 0)


def hide_unmapped_vacancies(engine) -> dict[str, int]:
    """Hide closed/noise telegram posts. Keep real vacancies visible for the 14-day TTL."""
    ensure_vacancy_extra_columns(engine)
    restore_dictionary_hidden_active_vacancies(engine)
    role_entries = load_role_dictionary(engine)
    select_sql = text(
        """
        SELECT
          v.id,
          v.role,
          v.specialty_number,
          v.stack::text AS stack,
          v.description,
          v.original_text,
          v.company,
          v.status,
          s.source_meta::text AS source_meta
        FROM vacancies v
        LEFT JOIN LATERAL (
          SELECT source_meta
          FROM sources
          WHERE entity_type = 'vacancy' AND entity_id = v.id
          ORDER BY created_at DESC
          LIMIT 1
        ) s ON TRUE
        WHERE COALESCE(v.status, 'active') <> 'hidden'
        ORDER BY v.updated_at DESC
        """
    )
    remap_sql = text(
        """
        UPDATE vacancies
        SET role = :role,
            specialty_number = :specialty_number,
            updated_at = NOW()
        WHERE id = CAST(:id AS uuid)
        """
    )
    hide_sql = text(
        """
        UPDATE vacancies
        SET status = 'hidden',
            specialty_number = NULL,
            close_reason = COALESCE(NULLIF(CAST(:close_reason AS text), ''), close_reason),
            closed_at = COALESCE(closed_at, NOW()),
            updated_at = NOW()
        WHERE id = CAST(:id AS uuid)
        """
    )
    delete_matches_sql = text("DELETE FROM matches WHERE vacancy_id = CAST(:id AS uuid)")

    scanned = remapped = hidden = kept = 0
    with engine.begin() as connection:
        rows = connection.execute(select_sql).mappings().all()
        scanned = len(rows)
        for row in rows:
            item = dict(row)
            item["source_meta"] = _parse_json_object(row.get("source_meta"))
            item["stack"] = _parse_stack_values(row.get("stack"))
            if item["source_meta"].get("manual_run"):
                item["manual_run"] = True
            mapping = map_role(
                role_entries,
                role=item.get("role"),
                description=" ".join(
                    str(part or "") for part in [item.get("description"), item.get("original_text")] if part
                ),
                stack=item.get("stack") or [],
            )
            action = _vacancy_dictionary_action(item, mapping)
            if action == "keep":
                kept += 1
                continue
            if action == "remap":
                remapped += 1
                connection.execute(
                    remap_sql,
                    {
                        "id": str(item["id"]),
                        "role": str(mapping.get("canonical_role") or "").strip(),
                        "specialty_number": int(mapping["specialty_number"]),
                    },
                )
                continue
            hidden += 1
            connection.execute(
                hide_sql,
                {
                    "id": str(item["id"]),
                    "close_reason": "invalid_vacancy:role_not_in_dictionary",
                },
            )
            connection.execute(delete_matches_sql, {"id": str(item["id"])})

    return {
        "scanned": scanned,
        "remapped": remapped,
        "hidden": hidden,
        "kept": kept,
    }


def hide_specialists_without_cv(engine) -> dict[str, int]:
    """Hide every specialist card that has no resume link and drop its matches.

    Import already marks such rows hidden, but table refresh used to reactivate
    them. This purge runs after that restore so they stay out of the UI.
    """
    ensure_specialist_extra_columns(engine)
    has_cv = matching_use_cases._specialist_has_cv_sql("s")
    hide_sql = text(
        f"""
        UPDATE specialists AS s
        SET status = 'hidden',
            updated_at = NOW()
        WHERE COALESCE(s.status, 'active') = 'active'
          AND NOT ({has_cv})
        """
    )
    delete_sql = text(
        f"""
        DELETE FROM matches AS m
        USING specialists AS s
        WHERE s.id = m.specialist_id
          AND COALESCE(s.status, 'active') = 'hidden'
          AND NOT ({has_cv})
        """
    )
    with engine.begin() as connection:
        hidden = int(connection.execute(hide_sql).rowcount or 0)
        connection.execute(delete_sql)
    return {"hidden": hidden}


def reactivate_table_specialists(engine) -> dict[str, int]:
    """Bring sheet/bench specialists back to the list even if dictionary mapping was incomplete.

    Legacy own_registry CV cards must stay hidden unless they are on the live own-bench
    registry. Otherwise morning full-refresh brings old duplicates back into «Наш бенч».
    """
    ensure_specialist_extra_columns(engine)
    query = text(
        f"""
        UPDATE specialists AS specialist
        SET status = 'active',
            updated_at = NOW()
        WHERE COALESCE(specialist.status, 'active') = 'hidden'
          AND NOT EXISTS (
            SELECT 1
            FROM own_specialists_registry hidden_own_reg
            WHERE hidden_own_reg.specialist_id = specialist.id
              AND hidden_own_reg.is_active = FALSE
              AND COALESCE(hidden_own_reg.last_error, '') = 'hidden_registry_row'
              AND NOT EXISTS (
                SELECT 1
                FROM own_specialists_registry live_own_reg
                WHERE live_own_reg.specialist_id = specialist.id
                  AND live_own_reg.is_active = TRUE
                  AND COALESCE(live_own_reg.parse_status, '') = 'ok'
              )
          )
          AND NOT EXISTS (
            SELECT 1
            FROM sources legacy_own_src
            WHERE legacy_own_src.entity_type = 'specialist'
              AND legacy_own_src.entity_id = specialist.id
              AND COALESCE(legacy_own_src.external_kind, '') = 'own_registry'
              AND NOT EXISTS (
                SELECT 1
                FROM own_specialists_registry live_own_reg
                WHERE live_own_reg.specialist_id = specialist.id
                  AND COALESCE(live_own_reg.is_active, TRUE) = TRUE
              )
          )
          AND (
            (
              COALESCE(specialist.is_internal, FALSE)
              AND EXISTS (
                SELECT 1
                FROM own_specialists_registry live_internal_reg
                WHERE live_internal_reg.specialist_id = specialist.id
                  AND COALESCE(live_internal_reg.is_active, TRUE) = TRUE
              )
            )
            OR EXISTS (
              SELECT 1
              FROM own_specialists_registry registry
              WHERE registry.specialist_id = specialist.id
                AND COALESCE(registry.is_active, TRUE) = TRUE
            )
            OR EXISTS (
              SELECT 1
              FROM sources src
              WHERE src.entity_type = 'specialist'
                AND src.entity_id = specialist.id
                AND COALESCE(src.external_kind, '') <> 'own_registry'
                AND COALESCE(src.source_meta ->> 'bench_origin', '') <> 'own'
                AND (
                  COALESCE(src.source_meta ->> 'bench_origin', '') IN ('partner', 'talentix')
                  OR src.source_meta -> 'row_map' IS NOT NULL
                  OR src.source_meta -> 'structured_fields' IS NOT NULL
                  OR COALESCE(src.external_kind, '') IN ('google_sheet', 'partner_sheet')
                )
            )
          )
          AND ({matching_use_cases._specialist_has_cv_sql("specialist")})
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query)
    restored = int(result.rowcount or 0)
    return {"restored": restored}


def _vacancy_duplicate_key(item: dict[str, Any]) -> tuple[str, str, str, tuple[str, ...], str]:
    role = _normalize_noise_text(item.get("canonical_role") or item.get("role"))
    grade = _normalize_noise_text(item.get("grade"))
    location = _normalize_noise_text(item.get("location"))
    stack = tuple(sorted(_normalize_noise_text(value) for value in (item.get("stack") or []) if _normalize_noise_text(value)))
    description = re.sub(r"https?://\S+", "", str(item.get("description") or item.get("original_text") or ""), flags=re.IGNORECASE)
    description = _normalize_noise_text(description)[:700]
    return role, grade, location, stack, description


def _vacancy_rate_priority(item: dict[str, Any]) -> tuple[int, str]:
    rate_value = item.get("rate_max") or item.get("rate_min") or 0
    try:
        rate = int(float(rate_value))
    except (TypeError, ValueError):
        rate = 0
    return rate, str(item.get("updated_at") or item.get("published_at") or item.get("created_at") or "")


def _dedupe_vacancies_by_requirements(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_key: dict[tuple[str, str, str, tuple[str, ...], str], dict[str, Any]] = {}
    order: list[tuple[str, str, str, tuple[str, ...], str]] = []
    for item in items:
        key = _vacancy_duplicate_key(item)
        if not any(key):
            order.append((str(item.get("id") or ""), "", "", tuple(), ""))
            by_key[order[-1]] = item
            continue
        current = by_key.get(key)
        if current is None:
            by_key[key] = item
            order.append(key)
            continue
        if _vacancy_rate_priority(item) > _vacancy_rate_priority(current):
            by_key[key] = item
    return [by_key[key] for key in order if key in by_key]
>>>>>>> gitlab-backend/master


def _looks_like_noise_vacancy(row: dict[str, Any]) -> bool:
    role_text = _clean_text(row.get("role"))
    canonical_role = _clean_text(row.get("canonical_role"))
    description_text = _clean_text(row.get("description"))
    original_text = _clean_text(row.get("original_text"))
    company_text = _clean_text(row.get("company"))
    chat_title = _clean_text(row.get("chat_title"))

    text_value = _normalize_noise_text(
        " ".join(
            part
            for part in [
                role_text,
                canonical_role,
                description_text,
                original_text,
                company_text,
                chat_title,
            ]
            if part
        )
    )
    if not text_value:
        return True

    if any(marker in text_value for marker in _NOISE_VACANCY_MARKERS):
        return True

    normalized_role = _normalize_noise_text(role_text)
<<<<<<< HEAD
    if normalized_role in _NOISE_VACANCY_TITLES:
        return True
    if normalized_role.startswith("коллеги, ") or normalized_role.startswith("всем "):
        return True

    has_meaningful_role = bool(canonical_role or role_text)
    has_supporting_context = bool(
        company_text
        or chat_title
        or row.get("rate_min")
        or row.get("rate_max")
        or row.get("grade")
        or row.get("location")
        or row.get("stack")
    )
    if not has_meaningful_role and not has_supporting_context:
        return True

    if not has_meaningful_role:
        low_signal_text = _normalize_noise_text(f"{description_text} {original_text}")
        if len(low_signal_text) < 16:
            return True

    if (
        not canonical_role
        and not row.get("grade")
        and not row.get("rate_min")
        and not row.get("rate_max")
        and not row.get("location")
        and len(normalized_role.split()) <= 3
        and len(normalized_role) <= 24
    ):
        return True

    if (
        not canonical_role
        and not company_text
        and not row.get("grade")
        and not row.get("rate_min")
        and not row.get("rate_max")
        and not row.get("location")
        and not row.get("stack")
        and len(normalized_role.split()) >= 5
    ):
        return True

    return False


def _entity_select(table: str, *, include_company: bool = False, include_internal: bool = False) -> str:
    extra_cols: list[str] = []
=======
    if normalized_role in _NOISE_VACANCY_TITLES and not description_text and not original_text:
        return True
    return False


def _normalize_noise_text(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


_NOISE_VACANCY_MARKERS = [
    "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b",
    "\u043a\u043b\u044e\u0447\u0435\u0432\u044b\u043c \u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0430\u043c",
    "\u043d\u0435 \u0441\u043c\u043e\u0442\u0440\u0438\u043c \u043f\u0435\u0440\u0435\u043a\u0443\u043f",
    "\u0441 \u043a\u0435\u043c \u0432\u044b \u043d\u0435 \u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0432\u0441\u0435\u043c \u0441\u043f\u0430\u0441\u0438\u0431\u043e",
    "\u043f\u043e\u0437\u0438\u0446\u0438\u044f \u0437\u0430\u043a\u0440\u044b\u0442\u0430",
    "\u0432\u0430\u043a\u0430\u043d\u0441\u0438\u044f \u0437\u0430\u043a\u0440\u044b\u0442\u0430",
    "\u043f\u043e\u0438\u0441\u043a \u0437\u0430\u043a\u0440\u044b\u0442",
    "\u043d\u0430\u0431\u043e\u0440 \u043d\u0430 \u0441\u0442\u043e\u043f\u0435",
    "\u043f\u0440\u043e\u0434\u043e\u043b\u0436\u0430\u0435\u043c \u043f\u043e\u0438\u0441\u043a \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
    "\u0438\u0449\u0435\u043c \u0435\u0449\u0435",
    "\u0435\u0449\u0435 +1 \u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u0435\u0449\u0435 1 \u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u043a\u043e\u0440\u0440\u0435\u043a\u0442\u0438\u0440\u043e\u0432\u043a\u0430 \u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d\u0438\u0439",
    "\u0434\u043e\u043f\u043e\u043b\u043d\u0438\u043b\u0438 \u0442\u0440\u0435\u0431\u043e\u0432\u0430\u043d\u0438\u044f",
    "\u0437\u0430\u043f\u0440\u043e\u0441 \u0441\u043d\u043e\u0432\u0430 \u0430\u043a\u0442\u0443\u0430\u043b\u0435\u043d",
    "\u0433\u043e\u0440\u044f\u0449\u0438\u0439 \u0437\u0430\u043f\u0440\u043e\u0441",
    "\u0432\u043e\u0437\u044c\u043c\u0443 \u043d\u0430 \u0440\u0430\u0441\u0441\u043c\u043e\u0442\u0440\u0435\u043d\u0438\u0435 \u0435\u0449\u0435",
    "\u043d\u043e\u0432\u044b\u0445 \u043d\u0435 \u0440\u0430\u0441\u0441\u043c\u0430\u0442\u0440\u0438\u0432\u0430\u0435\u043c",
    "\u0432\u0435\u0440\u043d\u0435\u043c\u0441\u044f \u0441 \u043e\u0441",
    "\u0440\u0435\u0437\u044e\u043c\u0435 \u043d\u0435 \u043d\u0443\u0436\u043d\u043e",
    "\u0436\u0434\u0443 \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
    "\u0440\u0435\u0437\u044e\u043c\u0435 \u0432\u043e\u0437\u044c\u043c\u0443",
    "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442",
    "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e",
    "\u0437\u0430\u0431\u044b\u043b \u0441\u043f\u0440\u043e\u0441\u0438\u0442\u044c",
    "\u0438\u043b\u0438 \u0442\u0430\u043a \u043b\u0443\u0447\u0448\u0435",
    "\u0430 \u0432\u044b \u0432\u043e\u043e\u0431\u0449\u0435 \u0437\u0430\u043c\u0435\u0442\u0438\u043b\u0438",
    "предлагаем специалиста",
    "предлагаю специалиста",
    "предлагаем кандидата",
    "предлагаю кандидата",
    "наш специалист",
    "наши специалисты",
    "наш кандидат",
    "наши кандидаты",
    "есть специалист",
    "есть кандидат",
    "выводим специалиста",
    "готовы предложить",
    "резюме кандидата",
    "cv кандидата",
    "специалист на бенче",
    "кандидат на бенче",
]

_NOISE_VACANCY_TITLES = {
    "",
    "-",
    "/",
    "\\",
    "s",
    "unknown",
    "\u2014",
    "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438 \u0432 \u043f\u043e\u0441\u0442\u0435",
    "\u0438 \u0442\u0443\u0442",
    "\u0442\u0443\u0442 \u0442\u043e\u0436\u0435",
    "\u0436\u0434\u0443 \u043a\u0430\u043d\u0434\u0438\u0434\u0430\u0442\u043e\u0432",
}

_INVALID_SPECIALIST_NAME_VALUES = {
    "",
    "-",
    ".",
    "/",
    "\\",
    "s",
    "unknown",
    "none",
    "null",
    "n/a",
    "\u2014",
    "\u043d\u0435\u0442",
    "\u043d\u0435\u0442\u0443",
    "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438",
    "\u043d\u0435\u0442 \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u0438 \u0432 \u043f\u043e\u0441\u0442\u0435",
    "\u0431\u0435\u043d\u0447",
    "\u043d\u0430\u0448 \u0431\u0435\u043d\u0447",
    "bench",
    "own bench",
    "own",
}


def _has_http_url(value: Any) -> bool:
    return bool(re.search(r"https?://", str(value or ""), flags=re.IGNORECASE))


def _public_telegram_url(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    return re.sub(r"(?i)https://t\.me/", "https://telegram.me/", value.strip())


def _has_vacancy_source_link(item: dict[str, Any]) -> bool:
    source_meta = item.get("source_meta") if isinstance(item.get("source_meta"), dict) else {}
    nested_meta = source_meta.get("external_metadata") if isinstance(source_meta, dict) else {}
    if not isinstance(nested_meta, dict):
        nested_meta = {}
    candidates = [
        item.get("source_url"),
        item.get("source_display"),
        source_meta.get("message_url"),
        source_meta.get("external_url"),
        source_meta.get("source_url"),
        source_meta.get("source_display"),
        nested_meta.get("message_url"),
        nested_meta.get("external_url"),
        nested_meta.get("source_url"),
    ]
    return any(_has_http_url(value) for value in candidates)


# Some partner bench sheets glue a file name / role and a Google Docs link
# onto the ФИО cell itself, e.g. "Юлия З | UX/UI Designer.docx" followed on the
# next line by "https://docs.google.com/document/d/.../edit". That whole blob
# passes the (deliberately loose) validity check below and used to show up
# verbatim as the specialist's name. Trim it down to just the name portion
# before validating.
_TRAILING_FILE_EXT_RE = re.compile(r"(?i)\.(docx?|pdf|xlsx?|csv|pptx?|rtf)\s*$")


def _strip_specialist_name_noise(value: str) -> str:
    text = str(value or "")
    if not text:
        return ""
    first_line = text.splitlines()[0]
    if _has_http_url(first_line):
        first_line = re.split(r"(?i)https?://|docs\.google\.com/", first_line, maxsplit=1)[0]
    if "|" in first_line:
        first_line = first_line.split("|", 1)[0]
    first_line = _TRAILING_FILE_EXT_RE.sub("", first_line)
    return re.sub(r"\s+", " ", first_line).strip()


def _looks_like_invalid_specialist_name(value: Any) -> bool:
    from app.services.specialist_quality import looks_like_garbage_person_name

    text_value = _clean_text(value)
    normalized = _normalize_noise_text(text_value)
    if not normalized or normalized in _INVALID_SPECIALIST_NAME_VALUES:
        return True
    if looks_like_garbage_person_name(text_value):
        return True
    if re.fullmatch(r"\d+(?:[.,]\d+)?", normalized):
        return True
    if re.fullmatch(r"[.\-_/\\\s]+", normalized):
        return True
    if re.search(r"\d", normalized) and re.search(r"(?:rub|rur|hour|/h|руб|час|\u20bd)", normalized):
        return True
    if len(normalized) <= 1:
        return True
    return False


def _specialist_display_name(item: dict[str, Any]) -> str:
    source_meta = item.get("source_meta") if isinstance(item.get("source_meta"), dict) else {}
    views = _source_meta_views(source_meta) if source_meta else []
    candidates: list[Any] = [
        source_meta.get("source_person_name") if source_meta else None,
        item.get("name"),
        item.get("candidate"),
        item.get("specialist"),
        _extract_manual_label(item.get("description"), ["Column 1", "\u0418\u043c\u044f", "Name"]),
        _extract_labeled_value(item.get("original_text"), ["\u0418\u043c\u044f", "\u0424\u0418\u041e", "Name", "Contact", "Column 1"]),
    ]
    for view in views:
        if not isinstance(view, dict):
            continue
        candidates.extend(
            [
                view.get("source_person_name"),
                view.get("name"),
                view.get("full_name"),
                view.get("contact"),
                view.get("candidate"),
                view.get("specialist"),
                _meta_header_value(
                    view,
                    "\u0418\u043c\u044f",
                    "\u0424\u0418\u041e",
                    "\u0424\u0430\u043c\u0438\u043b\u0438\u044f \u0438\u043c\u044f",
                    "\u041a\u0430\u043d\u0434\u0438\u0434\u0430\u0442",
                    "\u0421\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0441\u0442",
                    "Column 1",
                ),
            ]
        )
    for candidate in candidates:
        text_value = _strip_specialist_name_noise(_clean_text(candidate))
        if text_value and not _looks_like_invalid_specialist_name(text_value):
            return text_value
    return ""


def _has_valid_specialist_identity(item: dict[str, Any]) -> bool:
    return bool(_specialist_display_name(item))


def _format_rate_value(rate_min: Any, rate_max: Any, currency: Any) -> str | None:
    cur = _clean_text(currency, "RUB")
    if rate_max:
        return f"{rate_max} {cur}".strip()
    if rate_min:
        return f"{rate_min} {cur}".strip()
    return None


def _vacancy_display_title(item: dict[str, Any]) -> str:
    company = _clean_text(item.get("company"))
    if company and company not in {"—", "-", "Unknown"}:
        return company

    for labels in (
        ["Клиент", "Client", "Заказчик", "Компания", "Company"],
        ["Проект", "Project"],
    ):
        labeled = _extract_labeled_value(item.get("original_text"), labels)
        if labeled:
            return labeled

    source_meta = item.get("source_meta") if isinstance(item.get("source_meta"), dict) else {}
    for key in ("partner_company", "partner_name", "client", "company"):
        labeled = _clean_text(source_meta.get(key))
        if labeled:
            return labeled

    canonical = _clean_text(item.get("canonical_role"))
    if canonical and canonical not in {"Unknown", UNMAPPED_SPECIALIST_ROLE_LABEL}:
        return canonical

    role = _sanitize_role_text(item.get("role"))
    if role and role not in {"Unknown", UNMAPPED_SPECIALIST_ROLE_LABEL}:
        return role

    chat_title = _clean_text(item.get("chat_title")) or _clean_text(item.get("channel_title"))
    if chat_title:
        return chat_title

    for line in str(item.get("original_text") or "").splitlines()[:8]:
        candidate = _sanitize_role_text(line)
        if candidate and len(candidate) >= 4:
            return candidate

    return "—"


def _entity_select(
    table: str,
    *,
    include_company: bool = False,
    include_internal: bool = False,
    include_embedding: bool = True,
    include_text: bool = True,
    lite_source: bool = False,
) -> str:
    extra_cols: list[str] = []
    specialty_number_sql = "e.specialty_number"
>>>>>>> gitlab-backend/master
    if include_company:
        extra_cols.append("e.company")
        extra_cols.append("e.is_strategic")
        extra_cols.append("e.close_reason")
        extra_cols.append("e.closed_at")
<<<<<<< HEAD
    if include_internal:
        extra_cols.append("e.is_internal")
        extra_cols.append("e.hired_at")
    extra_sql = ",\n          ".join(extra_cols)
    if extra_sql:
        extra_sql = ",\n          " + extra_sql
=======
        extra_cols.append("e.pipeline_stage")
    if include_internal:
        extra_cols.append("e.is_internal")
        extra_cols.append("e.hired_at")
        extra_cols.append("e.public_id")
    extra_sql = ",\n          ".join(extra_cols)
    if extra_sql:
        extra_sql = ",\n          " + extra_sql
    embedding_sql = ",\n          e.embedding::text AS embedding_text" if include_embedding else ""
    text_sql = (
        "e.description,\n          e.original_text,"
        if include_text
        else "NULL AS description,\n          NULL AS original_text,"
    )
    if lite_source:
        lateral_sql = """
        LEFT JOIN LATERAL (
          SELECT
            COALESCE(
              CASE
                WHEN s.source_meta ->> 'message_date' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'message_date' AS timestamptz)
              END,
              CASE
                WHEN s.source_meta ->> 'published_at' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'published_at' AS timestamptz)
              END,
              s.created_at
            ) AS published_at,
            COALESCE(
              s.external_url,
              s.message_url,
              s.source_meta ->> 'source_url',
              s.source_meta ->> 'external_url'
            ) AS source_url,
            COALESCE(s.source_meta ->> 'source_display', s.external_url, s.message_url) AS source_display,
            s.source_meta::text AS source_meta,
            s.chat_title AS chat_title,
            NULL::text AS channel_title,
            NULL::text AS channel_username,
            s.sender_name AS sender_name
          FROM sources s
          WHERE s.entity_type = :entity_type AND s.entity_id = e.id
          ORDER BY s.created_at DESC
          LIMIT 1
        ) latest_src ON TRUE
        """
    else:
        lateral_sql = """
        LEFT JOIN LATERAL (
          SELECT
            COALESCE(
              raw.message_date,
              CASE
                WHEN s.source_meta ->> 'message_date' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'message_date' AS timestamptz)
              END,
              CASE
                WHEN s.source_meta ->> 'published_at' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'published_at' AS timestamptz)
              END
            ) AS published_at,
            COALESCE(
              s.external_url,
              s.message_url,
              s.source_meta ->> 'source_url',
              s.source_meta ->> 'external_url'
            ) AS source_url,
            COALESCE(s.source_meta ->> 'source_display', s.external_url, s.message_url) AS source_display,
            s.source_meta::text AS source_meta,
            s.chat_title AS chat_title,
            ch.title AS channel_title,
            ch.username AS channel_username,
            s.sender_name AS sender_name
          FROM sources s
          LEFT JOIN tg_messages_raw raw
            ON raw.message_url = s.message_url
            OR (
              s.channel_id IS NOT NULL
              AND raw.channel_id = s.channel_id
              AND (s.source_meta ->> 'raw_message_id') = CAST(raw.message_id AS text)
            )
          LEFT JOIN channels ch
            ON ch.telegram_id = COALESCE(s.channel_id, raw.channel_id)
          WHERE s.entity_type = :entity_type AND s.entity_id = e.id
          ORDER BY
            COALESCE(
              raw.message_date,
              CASE
                WHEN s.source_meta ->> 'message_date' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'message_date' AS timestamptz)
              END,
              CASE
                WHEN s.source_meta ->> 'published_at' ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                THEN CAST(s.source_meta ->> 'published_at' AS timestamptz)
              END
            ) DESC NULLS LAST,
            s.created_at DESC
          LIMIT 1
        ) latest_src ON TRUE
        """
>>>>>>> gitlab-backend/master
    return f"""
        SELECT
          e.id,
          e.role,
<<<<<<< HEAD
=======
          {specialty_number_sql},
>>>>>>> gitlab-backend/master
          e.stack::text AS stack,
          e.grade,
          e.experience_years,
          e.rate_min,
          e.rate_max,
          e.currency,
          e.location,
<<<<<<< HEAD
=======
          {text_sql}
          e.status,
          e.created_at,
          e.updated_at,
          e.expires_at{embedding_sql}
          {extra_sql},
          latest_src.published_at,
          latest_src.source_url,
          latest_src.source_display,
          latest_src.source_meta,
          latest_src.chat_title,
          latest_src.channel_title,
          latest_src.channel_username,
          latest_src.sender_name
        FROM {table} e
        {lateral_sql}
    """


def _vacancy_pipeline_filter_sql(alias: str, pipeline_stage: str | None) -> str:
    stage = str(pipeline_stage or "").strip().lower()
    if stage in {"", "all"}:
        return "TRUE"
    if stage == VACANCY_PIPELINE_INBOX:
        return f"COALESCE({alias}.pipeline_stage, '{VACANCY_PIPELINE_FUNNEL}') = '{VACANCY_PIPELINE_INBOX}'"
    return f"COALESCE({alias}.pipeline_stage, '{VACANCY_PIPELINE_FUNNEL}') <> '{VACANCY_PIPELINE_INBOX}'"


def promote_inbox_vacancies(engine, *, older_than: datetime | None = None) -> dict[str, int]:
    """Move inbox vacancies into the main funnel.

    When older_than is set, only vacancies created before that moment are promoted.
    Fresh imports that land in inbox during the same job stay on «Новые».
    """
    ensure_vacancy_extra_columns(engine)
    restore_dictionary_hidden_active_vacancies(engine)
    params: dict[str, object] = {}
    age_filter = ""
    if older_than is not None:
        age_filter = "AND COALESCE(created_at, updated_at, NOW()) < CAST(:older_than AS timestamptz)"
        params["older_than"] = older_than
    with engine.begin() as connection:
        result = connection.execute(
            text(
                f"""
                UPDATE vacancies
                SET pipeline_stage = '{VACANCY_PIPELINE_FUNNEL}',
                    updated_at = NOW()
                WHERE COALESCE(pipeline_stage, '{VACANCY_PIPELINE_FUNNEL}') = '{VACANCY_PIPELINE_INBOX}'
                  {age_filter}
                """
            ),
            params,
        )
    return {"promoted": int(result.rowcount or 0)}


def _vacancy_visible_where_sql(pipeline_stage: str | None) -> str:
    return f"""
        WHERE COALESCE(e.status, 'active') <> 'hidden'
          AND {matching_use_cases._frontend_vacancy_visible_filter_sql("e")}
          AND {_vacancy_pipeline_filter_sql("e", pipeline_stage)}
    """


def _vacancy_list_lite_where_sql(pipeline_stage: str | None) -> str:
    return f"""
        WHERE COALESCE(e.status, 'active') <> 'hidden'
          AND COALESCE(e.status, 'active') = 'active'
          AND COALESCE(
            e.expires_at,
            (
              SELECT COALESCE(
                CASE
                  WHEN lite_pub.source_meta ->> 'message_date' ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
                  THEN CAST(lite_pub.source_meta ->> 'message_date' AS timestamptz)
                END,
                CASE
                  WHEN lite_pub.source_meta ->> 'published_at' ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
                  THEN CAST(lite_pub.source_meta ->> 'published_at' AS timestamptz)
                END
              ) + INTERVAL '{VACANCY_TTL_CALENDAR_DAYS} days'
              FROM sources lite_pub
              WHERE lite_pub.entity_type = 'vacancy'
                AND lite_pub.entity_id = e.id
              ORDER BY lite_pub.created_at DESC
              LIMIT 1
            ),
            e.created_at + INTERVAL '{VACANCY_TTL_CALENDAR_DAYS} days'
          ) > NOW()
          AND EXISTS (
            SELECT 1
            FROM sources lite_src
            WHERE lite_src.entity_type = 'vacancy'
              AND lite_src.entity_id = e.id
          )
          AND {_vacancy_pipeline_filter_sql("e", pipeline_stage)}
    """


def _vacancy_order_sql_fast(sort_by: str | None) -> str:
    sort = str(sort_by or "published_desc").strip().lower()
    if sort in {"published_asc", "date_asc", "added_asc", "created_asc"}:
        return "ORDER BY e.created_at ASC NULLS LAST, e.id ASC"
    if sort in {"added", "added_desc", "created_desc"}:
        return "ORDER BY e.created_at DESC NULLS LAST, e.id DESC"
    if sort in {"updated", "updated_desc"}:
        return "ORDER BY e.updated_at DESC NULLS LAST, e.id DESC"
    return "ORDER BY e.updated_at DESC NULLS LAST, e.id DESC"


def _vacancy_list_fast_select_sql(pipeline_stage: str | None, *, sort_by: str | None = "published_desc") -> str:
    return f"""
        WITH page AS (
          SELECT
            e.id,
            e.role,
            e.specialty_number,
            e.stack::text AS stack,
            e.grade,
            e.experience_years,
            e.rate_min,
            e.rate_max,
            e.currency,
            e.location,
            e.status,
            e.created_at,
            e.updated_at,
            e.expires_at,
            e.company,
            e.is_strategic,
            e.close_reason,
            e.closed_at,
            e.pipeline_stage,
            LEFT(e.description, 1500) AS description,
            LEFT(e.original_text, 2500) AS original_text
          FROM vacancies e
          {_vacancy_list_lite_where_sql(pipeline_stage)}
          {_vacancy_order_sql_fast(sort_by)}
          LIMIT :limit OFFSET :offset
        )
        SELECT
          page.id,
          page.role,
          page.specialty_number,
          page.stack,
          page.grade,
          page.experience_years,
          page.rate_min,
          page.rate_max,
          page.currency,
          page.location,
          page.description,
          page.original_text,
          page.status,
          page.created_at,
          page.updated_at,
          page.expires_at,
          page.company,
          page.is_strategic,
          page.close_reason,
          page.closed_at,
          page.pipeline_stage,
          COALESCE(
            CASE
              WHEN latest_src.source_meta ->> 'message_date' ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
              THEN CAST(latest_src.source_meta ->> 'message_date' AS timestamptz)
            END,
            CASE
              WHEN latest_src.source_meta ->> 'published_at' ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}'
              THEN CAST(latest_src.source_meta ->> 'published_at' AS timestamptz)
            END,
            latest_src.created_at,
            page.created_at
          ) AS published_at,
          COALESCE(
            latest_src.external_url,
            latest_src.message_url,
            latest_src.source_meta ->> 'source_url',
            latest_src.source_meta ->> 'external_url'
          ) AS source_url,
          COALESCE(
            latest_src.source_meta ->> 'source_display',
            latest_src.external_url,
            latest_src.message_url
          ) AS source_display,
          latest_src.source_meta::text AS source_meta,
          latest_src.chat_title AS chat_title,
          NULL::text AS channel_title,
          NULL::text AS channel_username,
          latest_src.sender_name AS sender_name
        FROM page
        LEFT JOIN LATERAL (
          SELECT
            s.external_url,
            s.message_url,
            s.source_meta,
            s.chat_title,
            s.sender_name,
            s.created_at
          FROM sources s
          WHERE s.entity_type = 'vacancy'
            AND s.entity_id = page.id
          ORDER BY s.created_at DESC
          LIMIT 1
        ) latest_src ON TRUE
        {_vacancy_order_sql_fast(sort_by).replace("e.", "page.")}
    """


def _vacancy_count_lite_select_sql(pipeline_stage: str | None) -> str:
    return f"""
        SELECT COUNT(*)
        FROM vacancies e
        {_vacancy_list_lite_where_sql(pipeline_stage)}
    """


def _map_vacancy_row_lite(row: dict[str, Any]) -> dict[str, Any] | None:
    source_meta = _parse_json_object(row.get("source_meta"))
    partner_company = (
        _clean_text(source_meta.get("partner_company"))
        or _clean_text(source_meta.get("partner_name"))
        or _clean_text(source_meta.get("partner"))
        or _clean_text(source_meta.get("company_name"))
        or _clean_text(row.get("company"))
        or _clean_text(row.get("chat_title"))
    )
    if _is_our_funnel_vacancy({**row, "source_meta": source_meta, "partner_company": partner_company}):
        partner_company = OUR_FUNNEL_PARTNER_NAME
    original_text = _clean_text(row.get("original_text"))
    description = _clean_text(row.get("description"))
    stored_role = _clean_text(row.get("role"))
    extracted_role = _extract_labeled_value(original_text, ["Роль", "Role", "Позиция", "Position", "Специализация"])
    role = stored_role
    if not role or role.lower() in {"unknown", "none", "вакансия", "—", "-"}:
        role = extracted_role or stored_role or "Вакансия"
    published_at = (
        parse_datetime_value(row.get("published_at"))
        or parse_datetime_value(source_meta.get("message_date"))
        or parse_datetime_value(source_meta.get("published_at"))
        or parse_datetime_value(row.get("created_at"))
    )
    deadline_at = extract_vacancy_deadline(
        original_text,
        description,
        source_meta.get("deadline"),
        source_meta.get("expires_at"),
        now=published_at,
    )
    if deadline_at is None and published_at is not None:
        deadline_at = add_calendar_days(published_at, days=VACANCY_TTL_CALENDAR_DAYS)
    if deadline_at is not None and deadline_at <= datetime.now(timezone.utc):
        return None
    grade = _extract_grade_value(
        row.get("grade"),
        _extract_labeled_value(original_text, ["Грейд", "Grade", "Уровень", "Level"]),
        original_text,
        description,
    )
    table_rate = _table_rate_number(
        row.get("rate_max"),
        row.get("rate_min"),
        _extract_labeled_value(original_text, ["Ставка", "Rate", "Salary", "Зарплата", "Рейт"]),
    )
    mapped = {
        **row,
        "source_meta": source_meta,
        "stack": _clean_list(_parse_json_list(row.get("stack")) or []) or _parse_stack_values(
            _extract_labeled_value(original_text, ["Стек", "Stack", "Технологии"])
        ),
        "role": role,
        "canonical_role": role,
        "role_mapped": bool(stored_role and stored_role.lower() not in {"unknown", "none", "вакансия"}),
        "company": partner_company or _clean_text(row.get("company")),
        "partner_company": partner_company,
        "partner_name": partner_company,
        "location": _clean_text(row.get("location")) or _extract_labeled_value(original_text, ["Локация", "Location", "Город"]),
        "grade": grade,
        "published_at": published_at,
        "deadline_at": deadline_at,
        "source_url": _public_telegram_url(_clean_text(row.get("source_url"))),
        "source_display": _public_telegram_url(_clean_text(row.get("source_display"))),
        "chat_title": _clean_text(row.get("chat_title")),
        "channel_title": _clean_text(row.get("channel_title")),
        "channel_username": _clean_text(row.get("channel_username")),
        "sender_name": _clean_text(row.get("sender_name")),
        "added_by_name": _clean_text(source_meta.get("added_by_name")),
        "added_at": source_meta.get("added_at") or row.get("created_at"),
        "manual_run": bool(source_meta.get("manual_run")),
        "original_text": original_text,
        "description": description,
    }
    if table_rate and not mapped.get("rate_min") and not mapped.get("rate_max"):
        mapped["rate_max"] = table_rate
    return mapped


def _vacancy_order_sql(sort_by: str | None) -> str:
    sort = str(sort_by or "published_desc").strip().lower()
    if sort in {"published_asc", "date_asc"}:
        return "ORDER BY COALESCE(latest_src.published_at, e.created_at, e.updated_at) ASC NULLS LAST, e.id ASC"
    if sort in {"added", "added_desc", "created_desc"}:
        return "ORDER BY e.created_at DESC NULLS LAST, e.id DESC"
    if sort in {"added_asc", "created_asc"}:
        return "ORDER BY e.created_at ASC NULLS LAST, e.id ASC"
    if sort in {"updated", "updated_desc"}:
        return "ORDER BY e.updated_at DESC NULLS LAST, e.id DESC"
    return "ORDER BY COALESCE(latest_src.published_at, e.created_at, e.updated_at) DESC NULLS LAST, e.id DESC"


def _vacancy_list_select_sql(pipeline_stage: str | None, *, sort_by: str | None = "published_desc", lite: bool = True) -> str:
    return (
        _entity_select(
            "vacancies",
            include_company=True,
            include_embedding=False,
            include_text=not lite,
            lite_source=lite,
        )
        + f"""
        {_vacancy_visible_where_sql(pipeline_stage)}
        {_vacancy_order_sql(sort_by)}
        LIMIT :limit OFFSET :offset
        """
    )


def _vacancy_count_select_sql(pipeline_stage: str | None) -> str:
    return _vacancy_count_lite_select_sql(pipeline_stage)


def _vacancy_count_select_sql_legacy(pipeline_stage: str | None) -> str:
    return f"""
        SELECT COUNT(*)
        FROM vacancies e
        {_vacancy_visible_where_sql(pipeline_stage)}
    """


def list_vacancies(
    engine,
    *,
    limit: int = 50,
    offset: int = 0,
    pipeline_stage: str | None = VACANCY_PIPELINE_FUNNEL,
    sort_by: str | None = "published_desc",
    lite: bool = True,
) -> list[dict[str, Any]]:
    ensure_vacancy_extra_columns(engine)
    effective_limit = max(1, int(limit or 50))
    effective_offset = max(0, int(offset or 0))
    if lite:
        query = text(_vacancy_list_fast_select_sql(pipeline_stage, sort_by=sort_by))
        with engine.begin() as connection:
            rows = connection.execute(
                query,
                {"limit": effective_limit, "offset": effective_offset},
            ).mappings().all()
        return [item for item in (_map_vacancy_row_lite(dict(row)) for row in rows) if item is not None]

    _maybe_restore_dictionary_hidden_active_vacancies(engine)
    query = text(_vacancy_list_select_sql(pipeline_stage, sort_by=sort_by, lite=False))
    with engine.begin() as connection:
        rows = connection.execute(
            query,
            {
                "entity_type": "vacancy",
                "limit": effective_limit,
                "offset": effective_offset,
            },
        ).mappings().all()
    role_entries = load_role_dictionary(engine)
    items = [_map_entity_role(engine, dict(row), role_entries) for row in rows]
    return [item for item in (_normalize_vacancy_role_for_display(item) for item in items) if item is not None]


def count_vacancies(engine, *, pipeline_stage: str | None = VACANCY_PIPELINE_FUNNEL) -> int:
    ensure_vacancy_extra_columns(engine)
    cache_key = f"vacancies:{pipeline_stage or VACANCY_PIPELINE_FUNNEL}"
    return _cached_count(
        cache_key,
        lambda: _count_vacancies_uncached(engine, pipeline_stage=pipeline_stage),
    )


def _count_vacancies_uncached(engine, *, pipeline_stage: str | None = VACANCY_PIPELINE_FUNNEL) -> int:
    query = text(_vacancy_count_select_sql(pipeline_stage))
    with engine.begin() as connection:
        value = connection.execute(query).scalar_one()
    return int(value or 0)


def get_vacancy(engine, vacancy_id: str) -> dict[str, Any] | None:
    ensure_vacancy_extra_columns(engine)
    query = text(
        _entity_select("vacancies", include_company=True)
        + """
        WHERE e.id = CAST(:entity_id AS uuid)
        LIMIT 1
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query, {"entity_type": "vacancy", "entity_id": vacancy_id}).mappings().first()
    if not row:
        return None
    item = _map_entity_role(engine, dict(row), load_role_dictionary(engine))
    return _normalize_vacancy_role_for_display(item)


def _sql_normalized_url(value_sql: str) -> str:
    return f"LOWER(BTRIM(regexp_replace(regexp_replace(COALESCE({value_sql}, ''), '[?#].*$', ''), '/+$', '')))"


def _specialist_partner_source_url_sql(alias: str = "partner_src") -> str:
    return f"""
      COALESCE(
        {alias}.source_meta ->> 'partner_source_url',
        {alias}.external_url,
        {alias}.source_meta ->> 'external_url',
        {alias}.source_meta ->> 'source_url',
        {alias}.message_url,
        ''
      )
    """


def _specialist_partner_source_id_filter_sql(partner: str | None) -> str:
    source_ids = [
        source_id
        for source_id in known_bench_partner_source_ids_for_name(str(partner or ""))
        if re.fullmatch(r"[A-Za-z0-9_-]+", source_id)
    ]
    if not source_ids:
        return ""
    source_url_sql = _specialist_partner_source_url_sql()
    checks = " OR ".join(
        f"{source_url_sql} ILIKE '%/spreadsheets/d/{source_id}/%'" for source_id in source_ids
    )
    return f" OR ({checks})"


def _specialist_partner_filter_sql(partner: str | None) -> str:
    if not str(partner or "").strip():
        return ""
    if re.match(r"^https?://", str(partner or "").strip(), flags=re.IGNORECASE):
        source_url_sql = _sql_normalized_url(_specialist_partner_source_url_sql())
        partner_url_sql = _sql_normalized_url("CAST(:partner_url AS text)")
        return """
            AND EXISTS (
              SELECT 1
              FROM sources partner_src
              WHERE partner_src.entity_type = 'specialist'
                AND partner_src.entity_id = e.id
                AND {source_url_sql} = {partner_url_sql}
            )
        """.format(source_url_sql=source_url_sql, partner_url_sql=partner_url_sql)
    source_id_filter_sql = _specialist_partner_source_id_filter_sql(partner)
    fallback_like_sql = "" if source_id_filter_sql else """
              OR LOWER(CONCAT_WS(' ',
                partner_src.chat_title,
                partner_src.sender_name,
                partner_src.message_url,
                partner_src.external_url,
                partner_src.source_meta ->> 'source_sender_name',
                partner_src.source_meta ->> 'source_display'
              )) LIKE :partner_like
    """
    return """
        AND EXISTS (
          SELECT 1
          FROM sources partner_src
          WHERE partner_src.entity_type = 'specialist'
            AND partner_src.entity_id = e.id
            AND (
              LOWER(BTRIM(COALESCE(
                partner_src.source_meta ->> 'partner_company',
                partner_src.source_meta ->> 'partner_name',
                partner_src.source_meta ->> 'partner',
                partner_src.source_meta ->> 'company_name',
                partner_src.source_meta ->> 'company',
                ''
              ))) = :partner_exact
              {source_id_filter_sql}
              {fallback_like_sql}
            )
        )
    """.format(source_id_filter_sql=source_id_filter_sql, fallback_like_sql=fallback_like_sql)


def _specialist_partner_query_params(partner: str | None) -> dict[str, str]:
    raw_value = str(partner or "").strip()
    if not raw_value:
        return {}
    if re.match(r"^https?://", raw_value, flags=re.IGNORECASE):
        return {"partner_url": raw_value}
    value = re.sub(r"\s+", " ", raw_value.lower())
    return {"partner_exact": value, "partner_like": f"%{value}%"} if value else {}


def _specialist_table_visible_filter_sql(alias: str = "e") -> str:
    return (
        f"COALESCE({alias}.status, 'active') <> 'hidden'\n"
        f"          AND {matching_use_cases._specialist_has_cv_sql(alias)}"
    )


def _own_bench_list_membership_sql(alias: str = "e") -> str:
    """Who belongs to our bench in the specialists UI — broader than matching eligibility."""
    return f"""
          (
            COALESCE({alias}.is_internal, FALSE)
            OR EXISTS (
              SELECT 1
              FROM own_specialists_registry own_list_reg
              WHERE own_list_reg.specialist_id = {alias}.id
                AND COALESCE(own_list_reg.is_active, TRUE) = TRUE
            )
          )
    """


def _specialist_list_select(where_sql: str = "", *, lite: bool = True) -> str:
    own_flag_sql = _own_bench_list_membership_sql("e")
    filter_sql = where_sql.strip() or ""
    text_cols = (
        "NULL AS description,\n            LEFT(e.original_text, 2000) AS original_text,"
        if lite
        else "LEFT(e.description, 2000) AS description,\n            LEFT(e.original_text, 2000) AS original_text,"
    )
    match_count_col = "0 AS match_count" if lite else "COALESCE(match_counts.match_count, 0) AS match_count"
    match_count_join = ""
    if not lite:
        match_count_join = """
        LEFT JOIN (
          SELECT specialist_id, COUNT(*)::int AS match_count
          FROM matches
          WHERE specialist_id IN (SELECT id FROM page)
          GROUP BY specialist_id
        ) match_counts ON match_counts.specialist_id = e.id
        """
    return f"""
        WITH page AS (
          SELECT
            e.id,
            e.role,
            e.specialty_number,
            e.stack::text AS stack,
            e.grade,
            e.experience_years,
            e.rate_min,
            e.rate_max,
            e.currency,
            e.location,
            {text_cols}
            e.status,
            e.created_at,
            e.updated_at,
            e.expires_at,
            e.is_internal,
            e.hired_at,
            e.public_id
          FROM specialists e
          {filter_sql}
          ORDER BY e.updated_at DESC NULLS LAST, e.id DESC
          LIMIT :limit OFFSET :offset
        )
        SELECT
          e.id,
          e.role,
          e.specialty_number,
          e.stack,
          e.grade,
          e.experience_years,
          e.rate_min,
          e.rate_max,
          e.currency,
          e.location,
>>>>>>> gitlab-backend/master
          e.description,
          e.original_text,
          e.status,
          e.created_at,
          e.updated_at,
          e.expires_at,
<<<<<<< HEAD
          e.embedding::text AS embedding_text
          {extra_sql},
          (
            SELECT COALESCE(
              raw.message_date,
              NULLIF(s.source_meta ->> 'message_date', '')::timestamptz
            )
            FROM sources s
            LEFT JOIN tg_messages_raw raw
              ON raw.message_url = s.message_url
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY
              COALESCE(
                raw.message_date,
                NULLIF(s.source_meta ->> 'message_date', '')::timestamptz
              ) DESC NULLS LAST,
              s.created_at DESC
            LIMIT 1
          ) AS published_at,
          (
            SELECT s.message_url
            FROM sources s
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY s.created_at DESC
            LIMIT 1
          ) AS source_url,
          (
            SELECT COALESCE(s.source_meta ->> 'source_display', s.message_url, s.external_url)
            FROM sources s
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY s.created_at DESC
            LIMIT 1
          ) AS source_display,
          (
            SELECT s.source_meta::text
            FROM sources s
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY s.created_at DESC
            LIMIT 1
          ) AS source_meta,
          (
            SELECT s.chat_title
            FROM sources s
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY s.created_at DESC
            LIMIT 1
          ) AS chat_title,
          (
            SELECT s.sender_name
            FROM sources s
            WHERE s.entity_type = :entity_type AND s.entity_id = e.id
            ORDER BY s.created_at DESC
            LIMIT 1
          ) AS sender_name
        FROM {table} e
    """


def list_vacancies(engine, *, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
    query = text(
        _entity_select("vacancies", include_company=True)
        + """
        WHERE e.status <> 'hidden'
        ORDER BY published_at DESC NULLS LAST, e.updated_at DESC
        LIMIT :limit OFFSET :offset
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "vacancy", "limit": limit, "offset": offset}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    return [item for item in items if _is_recent_vacancy(item) and not _looks_like_noise_vacancy(item)]


def count_vacancies(engine) -> int:
    query = text(
        _entity_select("vacancies", include_company=True)
        + """
        WHERE e.status <> 'hidden'
        ORDER BY published_at DESC NULLS LAST, e.updated_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "vacancy"}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    return len([item for item in items if _is_recent_vacancy(item) and not _looks_like_noise_vacancy(item)])


def get_vacancy(engine, vacancy_id: str) -> dict[str, Any] | None:
    query = text(
        _entity_select("vacancies", include_company=True)
        + """
        WHERE e.id = CAST(:entity_id AS uuid)
        LIMIT 1
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query, {"entity_type": "vacancy", "entity_id": vacancy_id}).mappings().first()
    return _map_entity_role(engine, dict(row)) if row else None


def list_specialists(engine, *, limit: int = 50, offset: int = 0, bench_scope: str = "all") -> list[dict[str, Any]]:
    scope_sql = ""
    if bench_scope == "own":
        scope_sql = "AND COALESCE(e.is_internal, FALSE) = TRUE"
    elif bench_scope == "partner":
        scope_sql = "AND COALESCE(e.is_internal, FALSE) = FALSE"
    query = text(
        _entity_select("specialists", include_internal=True)
        + """
        WHERE e.status <> 'hidden'
        """
        + f"""
        {scope_sql}
        """
        + """
        ORDER BY e.updated_at DESC
        LIMIT :limit OFFSET :offset
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "specialist", "limit": limit, "offset": offset}).mappings().all()
    return [_map_entity_role(engine, dict(row)) for row in rows]


def count_specialists(engine, *, bench_scope: str = "all") -> int:
    scope_sql = ""
    if bench_scope == "own":
        scope_sql = "AND COALESCE(is_internal, FALSE) = TRUE"
    elif bench_scope == "partner":
        scope_sql = "AND COALESCE(is_internal, FALSE) = FALSE"
    query = text(
        """
        SELECT COUNT(*)
        FROM specialists
        WHERE status <> 'hidden'
        """
        + f"""
        {scope_sql}
        """
    )
    with engine.begin() as connection:
        return int(connection.execute(query).scalar_one())


def get_specialist(engine, specialist_id: str) -> dict[str, Any] | None:
    query = text(
        _entity_select("specialists", include_internal=True)
        + """
        WHERE e.id = CAST(:entity_id AS uuid)
=======
          e.is_internal,
          {own_flag_sql} AS is_own_bench_source,
          e.hired_at,
          e.public_id,
          latest_src.published_at,
          latest_src.source_url,
          latest_src.source_display,
          latest_src.source_meta,
          latest_src.chat_title,
          latest_src.channel_title,
          latest_src.channel_username,
          latest_src.sender_name,
          {match_count_col}
        FROM page e
        LEFT JOIN (
          SELECT DISTINCT ON (s.entity_id)
            s.entity_id,
            s.created_at AS published_at,
            COALESCE(
              s.external_url,
              s.message_url,
              s.source_meta ->> 'source_url',
              s.source_meta ->> 'external_url'
            ) AS source_url,
            COALESCE(s.source_meta ->> 'source_display', s.external_url, s.message_url) AS source_display,
            jsonb_strip_nulls(jsonb_build_object(
              'partner_company', s.source_meta ->> 'partner_company',
              'partner_name', s.source_meta ->> 'partner_name',
              'partner', s.source_meta ->> 'partner',
              'company_name', s.source_meta ->> 'company_name',
              'company', s.source_meta ->> 'company',
              'source_person_name', COALESCE(
                NULLIF(BTRIM((
                  SELECT own_name_reg.parsed_payload ->> 'name'
                  FROM own_specialists_registry own_name_reg
                  WHERE own_name_reg.specialist_id = s.entity_id
                    AND COALESCE(own_name_reg.is_active, TRUE) = TRUE
                    AND LOWER(BTRIM(COALESCE(own_name_reg.parsed_payload ->> 'name', '')))
                      NOT IN ('', '-', '—', 'бенч', 'наш бенч', 'bench', 'own bench', 'own')
                  ORDER BY own_name_reg.updated_at DESC NULLS LAST
                  LIMIT 1
                )), ''),
                s.source_meta ->> 'source_person_name'
              ),
              'source_display', s.source_meta ->> 'source_display',
              'bench_origin', s.source_meta ->> 'bench_origin',
              'manual_run', s.source_meta ->> 'manual_run',
              'resume_url', s.source_meta ->> 'resume_url',
              'cv_url', s.source_meta ->> 'cv_url',
              'external_url', COALESCE(s.external_url, s.source_meta ->> 'external_url'),
              'source_url', COALESCE(
                s.source_meta ->> 'source_url',
                s.external_url,
                s.message_url
              ),
              'partner_source_url', COALESCE(
                s.source_meta ->> 'partner_source_url',
                s.external_url,
                s.message_url
              ),
              'row_map', s.source_meta -> 'row_map',
              'structured_fields', s.source_meta -> 'structured_fields'
            ))::text AS source_meta,
            s.chat_title AS chat_title,
            NULL::text AS channel_title,
            NULL::text AS channel_username,
            s.sender_name AS sender_name
          FROM sources s
          WHERE s.entity_type = :entity_type
            AND s.entity_id IN (SELECT id FROM page)
          ORDER BY s.entity_id, s.created_at DESC NULLS LAST
        ) latest_src ON latest_src.entity_id = e.id
        {match_count_join}
        ORDER BY e.updated_at DESC NULLS LAST, e.id DESC
    """


def list_specialists(
    engine,
    *,
    limit: int = 50,
    offset: int = 0,
    bench_scope: str = "all",
    partner: str | None = None,
    lite: bool = True,
) -> list[dict[str, Any]]:
    ensure_specialist_extra_columns(engine)
    if int(limit or 0) <= 0:
        return []
    scope_sql = ""
    status_sql = f"WHERE {_specialist_table_visible_filter_sql('e')}"
    own_condition = _own_bench_list_membership_sql("e")
    partner_sql = _specialist_partner_filter_sql(partner)
    if bench_scope == "own":
        scope_sql = f"AND {own_condition}"
    elif bench_scope == "partner":
        scope_sql = f"AND NOT {own_condition}"
    where_sql = f"{status_sql}\n        {scope_sql}\n        {partner_sql}"
    query = text(_specialist_list_select(where_sql, lite=lite))
    with engine.begin() as connection:
        params = {"entity_type": "specialist", "limit": limit, "offset": offset}
        params.update(_specialist_partner_query_params(partner))
        rows = connection.execute(query, params).mappings().all()
    role_entries = load_role_dictionary(engine)
    if lite:
        items = [_map_entity_role(engine, dict(row), role_entries, light=True) for row in rows]
        return [item for item in items if item is not None]
    items = [_map_entity_role(engine, dict(row), role_entries) for row in rows]
    return [item for item in (_normalize_specialist_role_for_display(item) for item in items) if item is not None]


def count_specialists(engine, *, bench_scope: str = "all", partner: str | None = None) -> int:
    cache_key = f"specialists:{bench_scope}:{partner or ''}"
    return _cached_count(
        cache_key,
        lambda: _count_specialists_uncached(engine, bench_scope=bench_scope, partner=partner),
    )


def _count_specialists_uncached(engine, *, bench_scope: str = "all", partner: str | None = None) -> int:
    ensure_specialist_extra_columns(engine)
    scope_sql = ""
    status_sql = f"WHERE {_specialist_table_visible_filter_sql('e')}"
    own_condition = _own_bench_list_membership_sql("e")
    partner_sql = _specialist_partner_filter_sql(partner)
    if bench_scope == "own":
        scope_sql = f"AND {own_condition}"
    elif bench_scope == "partner":
        scope_sql = f"AND NOT {own_condition}"
    query = text(
        f"""
        SELECT COUNT(*)
        FROM specialists e
        {status_sql}
        {scope_sql}
        {partner_sql}
        """
    )
    with engine.begin() as connection:
        params = {"entity_type": "specialist"}
        params.update(_specialist_partner_query_params(partner))
        value = connection.execute(query, params).scalar_one()
    return int(value or 0)


def _specialist_totals_select_sql(partner: str | None = None) -> str:
    status_sql = f"WHERE {_specialist_table_visible_filter_sql('e')}"
    own_condition = _own_bench_list_membership_sql("e")
    partner_sql = _specialist_partner_filter_sql(partner)
    return f"""
        SELECT
          COUNT(*) AS all_count,
          COUNT(*) FILTER (WHERE {own_condition}) AS own_count,
          COUNT(*) FILTER (WHERE NOT {own_condition}) AS partner_count
        FROM specialists e
        {status_sql}
        {partner_sql}
    """


def count_specialists_by_scope(engine, *, partner: str | None = None) -> dict[str, int]:
    ensure_specialist_extra_columns(engine)
    query = text(_specialist_totals_select_sql(partner))
    with engine.begin() as connection:
        params = {"entity_type": "specialist"}
        params.update(_specialist_partner_query_params(partner))
        row = connection.execute(query, params).mappings().one()
    return {
        "all": int(row.get("all_count") or 0),
        "own": int(row.get("own_count") or 0),
        "partner": int(row.get("partner_count") or 0),
    }


def get_specialist(engine, specialist_id: str) -> dict[str, Any] | None:
    ensure_specialist_extra_columns(engine)
    query = text(
        _entity_select("specialists", include_internal=True)
        + f"""
        WHERE e.id = CAST(:entity_id AS uuid)
          AND {_specialist_table_visible_filter_sql('e')}
>>>>>>> gitlab-backend/master
        LIMIT 1
        """
    )
    with engine.begin() as connection:
<<<<<<< HEAD
        row = connection.execute(query, {"entity_type": "specialist", "entity_id": specialist_id}).mappings().first()
    return _map_entity_role(engine, dict(row)) if row else None
=======
        row = connection.execute(
            query,
            {"entity_type": "specialist", "entity_id": specialist_id},
        ).mappings().first()
    if not row:
        return None
    item = _map_entity_role(engine, dict(row), load_role_dictionary(engine))
    return _normalize_specialist_role_for_display(item)
>>>>>>> gitlab-backend/master


def list_managed_entities(
    engine,
    *,
    entity_type: str,
    limit: int = 50,
    offset: int = 0,
    bench_scope: str = "all",
) -> list[dict[str, Any]]:
    if entity_type == "vacancy":
        query = text(
<<<<<<< HEAD
            _entity_select("vacancies", include_company=True)
=======
            _entity_select("vacancies", include_company=True, include_embedding=False)
>>>>>>> gitlab-backend/master
            + """
            ORDER BY e.updated_at DESC
            LIMIT :limit OFFSET :offset
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(query, {"entity_type": "vacancy", "limit": limit, "offset": offset}).mappings().all()
<<<<<<< HEAD
        items = [_map_entity_role(engine, dict(row)) for row in rows]
=======
        role_entries = load_role_dictionary(engine)
        items = [_map_entity_role(engine, dict(row), role_entries) for row in rows]
>>>>>>> gitlab-backend/master
        managed: list[dict[str, Any]] = []
        for item in items:
            managed.append(
                {
                    "id": str(item.get("id") or ""),
                    "entity_type": "vacancy",
<<<<<<< HEAD
                    "title": _clean_text(item.get("company")) or _clean_text(item.get("canonical_role")) or _clean_text(item.get("role")) or "—",
                    "role": _clean_text(item.get("role")) or "—",
                    "canonical_role": _clean_text(item.get("canonical_role")) or None,
=======
                    "title": _vacancy_display_title(item),
                    "role": _clean_text(item.get("role")) or "—",
                    "canonical_role": _clean_text(item.get("canonical_role")) or None,
                    "specialty_number": item.get("specialty_number"),
>>>>>>> gitlab-backend/master
                    "grade": _clean_text(item.get("grade")) or None,
                    "rate": _format_rate_value(item.get("rate_min"), item.get("rate_max"), item.get("currency")),
                    "location": _clean_text(item.get("location")) or None,
                    "owner": _clean_text((item.get("source_meta") or {}).get("manager_name")) or _clean_text(item.get("chat_title")) or None,
                    "status": _clean_text(item.get("status")) or None,
                    "source_url": _clean_text(item.get("source_url")) or None,
                    "source_display": _clean_text(item.get("source_display")) or None,
                    "is_internal": None,
                    "updated_at": item.get("updated_at"),
                }
            )
        return managed

    items = list_specialists(engine, limit=limit, offset=offset, bench_scope=bench_scope)
    managed = []
    for item in items:
        source_meta = item.get("source_meta") or {}
        managed.append(
            {
                "id": str(item.get("id") or ""),
                "entity_type": "specialist",
<<<<<<< HEAD
                "title": _clean_text(source_meta.get("source_person_name"))
=======
                "title": _clean_text(item.get("name"))
                or _clean_text(source_meta.get("source_person_name"))
>>>>>>> gitlab-backend/master
                or _extract_manual_label(item.get("description"), ["Column 1", "Имя", "Name"])
                or _clean_text(item.get("canonical_role"))
                or _clean_text(item.get("role"))
                or "—",
                "role": _clean_text(item.get("role")) or "—",
                "canonical_role": _clean_text(item.get("canonical_role")) or None,
<<<<<<< HEAD
=======
                "specialty_number": item.get("specialty_number"),
>>>>>>> gitlab-backend/master
                "grade": _clean_text(item.get("grade")) or None,
                "rate": _format_rate_value(item.get("rate_min"), item.get("rate_max"), item.get("currency")),
                "location": _clean_text(item.get("location")) or None,
                "owner": _clean_text((item.get("source_meta") or {}).get("manager_name")) or None,
                "status": _clean_text(item.get("status")) or None,
                "source_url": _clean_text(item.get("source_url")) or None,
                "source_display": _clean_text(item.get("source_display")) or None,
                "is_internal": bool(item.get("is_internal")),
                "updated_at": item.get("updated_at"),
            }
        )
    return managed


def get_managed_entity(engine, *, entity_type: str, entity_id: str) -> dict[str, Any] | None:
    if entity_type == "vacancy":
        item = get_vacancy(engine, entity_id)
        if not item:
            return None
        return {
            "id": str(item.get("id") or ""),
            "entity_type": "vacancy",
<<<<<<< HEAD
            "title": _clean_text(item.get("company")) or _clean_text(item.get("canonical_role")) or _clean_text(item.get("role")) or "—",
            "role": _clean_text(item.get("role")) or "—",
            "canonical_role": _clean_text(item.get("canonical_role")) or None,
=======
            "title": _vacancy_display_title(item),
            "role": _clean_text(item.get("role")) or "—",
            "canonical_role": _clean_text(item.get("canonical_role")) or None,
            "specialty_number": item.get("specialty_number"),
>>>>>>> gitlab-backend/master
            "grade": _clean_text(item.get("grade")) or None,
            "rate": _format_rate_value(item.get("rate_min"), item.get("rate_max"), item.get("currency")),
            "location": _clean_text(item.get("location")) or None,
            "owner": _clean_text((item.get("source_meta") or {}).get("manager_name")) or _clean_text(item.get("chat_title")) or None,
            "status": _clean_text(item.get("status")) or None,
            "source_url": _clean_text(item.get("source_url")) or None,
            "source_display": _clean_text(item.get("source_display")) or None,
            "is_internal": None,
            "updated_at": item.get("updated_at"),
        }
    item = get_specialist(engine, entity_id)
    if not item:
        return None
    source_meta = item.get("source_meta") or {}
    return {
        "id": str(item.get("id") or ""),
        "entity_type": "specialist",
<<<<<<< HEAD
        "title": _clean_text(source_meta.get("source_person_name"))
=======
        "title": _clean_text(item.get("name"))
        or _clean_text(source_meta.get("source_person_name"))
>>>>>>> gitlab-backend/master
        or _extract_manual_label(item.get("description"), ["Column 1", "Имя", "Name"])
        or _clean_text(item.get("canonical_role"))
        or _clean_text(item.get("role"))
        or "—",
        "role": _clean_text(item.get("role")) or "—",
        "canonical_role": _clean_text(item.get("canonical_role")) or None,
<<<<<<< HEAD
=======
        "specialty_number": item.get("specialty_number"),
>>>>>>> gitlab-backend/master
        "grade": _clean_text(item.get("grade")) or None,
        "rate": _format_rate_value(item.get("rate_min"), item.get("rate_max"), item.get("currency")),
        "location": _clean_text(item.get("location")) or None,
        "owner": _clean_text((item.get("source_meta") or {}).get("manager_name")) or None,
        "status": _clean_text(item.get("status")) or None,
        "source_url": _clean_text(item.get("source_url")) or None,
        "source_display": _clean_text(item.get("source_display")) or None,
        "is_internal": bool(item.get("is_internal")),
        "updated_at": item.get("updated_at"),
    }


def update_managed_entity(engine, *, entity_type: str, entity_id: str, payload: dict[str, Any]) -> dict[str, Any] | None:
    safe_statuses = {"active", "hidden", "closed", "hired"}
    role = str(payload.get("role") or "").strip() or None
    grade = str(payload.get("grade") or "").strip() or None
    location = str(payload.get("location") or "").strip() or None
    status = str(payload.get("status") or "").strip() or None
    currency = str(payload.get("currency") or "").strip() or None
    if status and status not in safe_statuses:
        status = None

    if entity_type == "vacancy":
        query = text(
            """
            UPDATE vacancies
            SET role = COALESCE(CAST(:role AS text), role),
                company = COALESCE(CAST(:company AS text), company),
                grade = COALESCE(CAST(:grade AS varchar), grade),
                location = COALESCE(CAST(:location AS text), location),
                rate_min = COALESCE(:rate_min, rate_min),
                rate_max = COALESCE(:rate_max, rate_max),
                currency = COALESCE(CAST(:currency AS varchar), currency),
                status = COALESCE(CAST(:status AS varchar), status),
                updated_at = NOW()
            WHERE id = CAST(:entity_id AS uuid)
            """
        )
        params = {
            "entity_id": entity_id,
            "role": role,
            "company": str(payload.get("title") or payload.get("company") or "").strip() or None,
            "grade": grade,
            "location": location,
            "rate_min": payload.get("rate_min"),
            "rate_max": payload.get("rate_max"),
            "currency": currency,
            "status": status,
        }
    else:
        title_value = str(payload.get("title") or "").strip()
        query = text(
            """
            UPDATE specialists
            SET role = COALESCE(CAST(:role AS text), role),
                grade = COALESCE(CAST(:grade AS varchar), grade),
                location = COALESCE(CAST(:location AS text), location),
                description = COALESCE(CAST(:description AS text), description),
                rate_min = COALESCE(:rate_min, rate_min),
                rate_max = COALESCE(:rate_max, rate_max),
                currency = COALESCE(CAST(:currency AS varchar), currency),
                status = COALESCE(CAST(:status AS varchar), status),
                is_internal = COALESCE(:is_internal, is_internal),
                updated_at = NOW()
            WHERE id = CAST(:entity_id AS uuid)
            """
        )
        params = {
            "entity_id": entity_id,
            "role": role,
            "grade": grade,
            "location": location,
            "description": (f"Column 1: {title_value}\n" if title_value else None),
            "rate_min": payload.get("rate_min"),
            "rate_max": payload.get("rate_max"),
            "currency": currency,
            "status": status,
            "is_internal": payload.get("is_internal"),
        }

    with engine.begin() as connection:
        connection.execute(query, params)
    return get_managed_entity(engine, entity_type=entity_type, entity_id=entity_id)


def hide_managed_entity(engine, *, entity_type: str, entity_id: str) -> dict[str, Any] | None:
    table = "vacancies" if entity_type == "vacancy" else "specialists"
    with engine.begin() as connection:
        connection.execute(text(f"UPDATE {table} SET status='hidden', updated_at=NOW() WHERE id = CAST(:entity_id AS uuid)"), {"entity_id": entity_id})
    return get_managed_entity(engine, entity_type=entity_type, entity_id=entity_id)


def list_sources_for_entity(engine, entity_type: str, entity_id: str) -> list[dict[str, Any]]:
    query = text(
        """
        SELECT
          id,
          entity_type,
          entity_id,
          chat_title,
          sender_id,
          sender_name,
          message_url,
          external_url,
          external_kind,
          external_locator,
          source_type,
          raw_text,
          source_meta::text AS source_meta,
          created_at
        FROM sources
        WHERE entity_type = :entity_type
          AND entity_id = CAST(:entity_id AS uuid)
        ORDER BY created_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": entity_type, "entity_id": entity_id}).mappings().all()
    return [dict(row) for row in rows]


def _resolve_own_bench_url(engine) -> str:
<<<<<<< HEAD
    return str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
=======
    return get_effective_setting(engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL)
>>>>>>> gitlab-backend/master


def get_vacancy_matches(engine, ollama, vacancy_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    vacancy = get_vacancy(engine, vacancy_id)
    if vacancy is None:
        return None, []
    query_emb = _parse_embedding_text(vacancy.get("embedding_text"))
<<<<<<< HEAD
    if not query_emb and ollama is not None:
        query_emb = ollama.embed(build_search_text(vacancy))
    hits = matching_use_cases.search_specialists(
        engine,
        query_emb,
        build_search_text(vacancy),
        limit,
=======
    hits = matching_use_cases.search_specialists(
        engine,
        query_emb if query_emb else None,
        build_search_text(vacancy),
        max(limit * 10, 80),
>>>>>>> gitlab-backend/master
        own_bench_url=_resolve_own_bench_url(engine),
        vector_dim=768,
        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
    )
    ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, hits)
<<<<<<< HEAD
    return vacancy, ranked_hits[:limit]
=======
    filtered_hits = matching_use_cases.prefer_own_bench_hits(
        [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
    )
    return vacancy, filtered_hits[:limit]


def match_vacancy_to_specialists(engine, ollama, vacancy_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    vacancy, hits = get_vacancy_matches(engine, ollama, vacancy_id, limit=limit)
    if vacancy is None:
        return None, []
    matching_use_cases.upsert_matches(engine, vacancy_id, hits)
    return vacancy, hits


def get_vacancy_stored_matches(engine, vacancy_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    vacancy = get_vacancy(engine, vacancy_id)
    if vacancy is None:
        return None, []
    hits = matching_use_cases.list_stored_specialist_matches_for_vacancy(
        engine,
        vacancy,
        limit=limit,
        own_bench_url=_resolve_own_bench_url(engine),
    )
    return vacancy, hits


def run_vacancy_match_progressive(
    engine,
    ollama,
    job_id: str,
    vacancy_id: str,
    *,
    limit: int = 20,
) -> dict[str, Any]:
    from app.use_cases.jobs import update_job_result_partial

    effective_limit = max(1, min(int(limit), 100))
    vacancy = get_vacancy(engine, vacancy_id)
    if vacancy is None:
        raise ValueError("vacancy_not_found")

    with engine.begin() as connection:
        connection.execute(
            text("DELETE FROM matches WHERE vacancy_id = CAST(:vacancy_id AS uuid)"),
            {"vacancy_id": vacancy_id},
        )

    update_job_result_partial(
        engine,
        job_id,
        {"phase": "search", "progress": 8, "matched_so_far": 0, "total": 0, "vacancy_id": vacancy_id},
    )

    query_emb = _parse_embedding_text(vacancy.get("embedding_text"))
    candidate_limit = max(effective_limit * 5, 40)
    hits = matching_use_cases.search_specialists(
        engine,
        query_emb if query_emb else None,
        build_search_text(vacancy),
        candidate_limit,
        own_bench_url=_resolve_own_bench_url(engine),
        vector_dim=768,
        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
    )

    update_job_result_partial(
        engine,
        job_id,
        {"phase": "rank", "progress": 22, "candidates": len(hits), "matched_so_far": 0, "vacancy_id": vacancy_id},
    )

    ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, hits)
    # Ниже порога совпадения кандидаты всё равно не попадут в БД, поэтому и в счётчике
    # прогресса их показывать нельзя: иначе подбор «находит» людей, которых потом нет в выдаче.
    eligible_hits = matching_use_cases.prefer_own_bench_hits(
        [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
    )
    final_hits = eligible_hits[:effective_limit]
    accumulated: list[dict[str, Any]] = []
    batch_size = 2

    for index in range(0, len(final_hits), batch_size):
        accumulated.extend(final_hits[index : index + batch_size])
        matching_use_cases.upsert_matches(engine, vacancy_id, accumulated)
        progress = 25 + int((len(accumulated) / max(len(final_hits), 1)) * 70)
        update_job_result_partial(
            engine,
            job_id,
            {
                "phase": "publish",
                "progress": min(progress, 96),
                "matched_so_far": len(accumulated),
                "total": len(final_hits),
                "vacancy_id": vacancy_id,
            },
        )
        if index + batch_size < len(final_hits):
            time.sleep(0.25)

    result = {
        "vacancy_id": vacancy_id,
        "total": len(accumulated),
        "matched_so_far": len(accumulated),
        "progress": 100,
        "phase": "done",
        "candidates": len(hits),
        "ranked": len(ranked_hits),
        "below_threshold": len(ranked_hits) - len(eligible_hits),
    }
    update_job_result_partial(engine, job_id, result)
    return result
>>>>>>> gitlab-backend/master


def get_specialist_matches(engine, ollama, specialist_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    specialist = get_specialist(engine, specialist_id)
    if specialist is None:
        return None, []
    query_emb = _parse_embedding_text(specialist.get("embedding_text"))
<<<<<<< HEAD
    if not query_emb and ollama is not None:
        query_emb = ollama.embed(build_search_text(specialist))
    hits = matching_use_cases.search_vacancies(
        engine,
        query_emb,
        build_search_text(specialist),
        limit,
=======
    hits = matching_use_cases.search_vacancies(
        engine,
        query_emb if query_emb else None,
        build_search_text(specialist),
        max(limit * 10, 80),
>>>>>>> gitlab-backend/master
        vector_dim=768,
        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
    )
    ranked_hits = matching_use_cases.rank_vacancy_hits(specialist, hits)
    return specialist, ranked_hits[:limit]


def _format_rate(hit: dict[str, Any]) -> str:
    rate_min = hit.get("rate_min")
    rate_max = hit.get("rate_max")
    currency = _clean_text(hit.get("currency"))
<<<<<<< HEAD
    if rate_min and rate_max:
        return f"от {rate_min} до {rate_max} {currency}".strip()
    if rate_min:
        return f"от {rate_min} {currency}".strip()
    if rate_max:
        return f"до {rate_max} {currency}".strip()
    return "—"


def _extract_manual_label(text_value: Any, labels: list[str]) -> str:
    source = _repair_text_value(text_value)
=======
    if rate_max:
        return f"{rate_max} {currency}".strip()
    if rate_min:
        return f"{rate_min} {currency}".strip()
    return "-"

def _extract_manual_label(text_value: Any, labels: list[str]) -> str:
    source = repair_mojibake_text(text_value) or str(text_value or "").strip()
>>>>>>> gitlab-backend/master
    if not source:
        return ""
    for label in labels:
        pattern = re.compile(rf"(?im)^(?:{label})\s*[:\-]\s*(.+?)\s*$")
        match = pattern.search(source)
        if match:
            return str(match.group(1) or "").strip()
    return ""


<<<<<<< HEAD
def _extract_manual_specialist_card_details(hit: dict[str, Any]) -> dict[str, str]:
    source_display = _repair_text_value(hit.get("source_display"))
    original_text = _repair_text_value(hit.get("original_text"))
    name = (
        _extract_manual_label(original_text, ["Имя", "Name", "Column 1"])
        or _extract_manual_label(source_display.replace("; ", "\n"), ["Специалист", "Кандидат", "Имя"])
    )
=======
_ROLE_LIKE_DISPLAY_NAME_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|designer|manager|architect|analyst|consultant|specialist|candidate|"
    r"разработчик|дизайнер|менеджер|архитектор|аналитик|консультант|специалист|кандидат|"
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead|sap|abap|1c|1с"
    r")\b"
)
_INVALID_DISPLAY_NAME_VALUES = {"-", "—", "null", "none", "unknown", "n/a"}


def _manual_name_tokens(value: Any) -> list[str]:
    return [token.casefold() for token in re.findall(r"[A-Za-zА-Яа-яЁё]+", str(value or "").strip()) if len(token) >= 2]


def _is_grounded_manual_name(value: Any, *sources: Any) -> bool:
    candidate = str(value or "").strip()
    if not candidate or candidate.casefold() in _INVALID_DISPLAY_NAME_VALUES:
        return False
    if any(ch.isdigit() for ch in candidate):
        return False
    if _ROLE_LIKE_DISPLAY_NAME_RE.search(candidate):
        return False
    tokens = _manual_name_tokens(candidate)
    if not tokens:
        return False
    haystack = " ".join(str(source or "").strip() for source in sources if str(source or "").strip()).casefold()
    if not haystack:
        return False
    return all(token in haystack for token in tokens)


def _source_meta_candidate_name(source_meta: Any) -> str:
    if not isinstance(source_meta, dict):
        return ""
    candidates: list[Any] = []
    for key in ("structured_fields", "row_map"):
        view = source_meta.get(key) or {}
        if isinstance(view, dict):
            candidates.extend([view.get("name"), view.get("full_name"), view.get("candidate"), view.get("specialist")])
            candidates.append(
                _meta_header_value(
                    view,
                    "\u0418\u043c\u044f",
                    "\u0424\u0418\u041e",
                    "\u0424\u0430\u043c\u0438\u043b\u0438\u044f \u0438\u043c\u044f",
                    "\u041a\u0430\u043d\u0434\u0438\u0434\u0430\u0442",
                    "\u0421\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0441\u0442",
                    "Column 1",
                )
            )
    candidates.extend([source_meta.get("source_person_name"), source_meta.get("name")])
    for value in candidates:
        candidate = str(value or "").strip()
        if candidate:
            return candidate
    return ""


def _api_score_components(components: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in (components or {}).items():
        if isinstance(value, (int, float)):
            out[key] = round(float(value), 4)
        elif isinstance(value, list):
            out[key] = _clean_list(value)
        elif value is None:
            out[key] = None
        else:
            out[key] = _clean_text(value)
    return out


def _component_percent(value: Any) -> int:
    try:
        return max(0, min(100, round(float(value or 0.0) * 100)))
    except (TypeError, ValueError):
        return 0


def _score_explanation(hit: dict[str, Any]) -> str:
    components = hit.get("score_components") or {}
    final_score = hit.get("sim")
    if final_score is None:
        final_score = components.get("final_score")
    detail_keys = ("primary_score", "stack_score", "secondary_score", "grade_score", "location_score", "semantic_score")
    if components.get("stored_match_score") is not None and not any(
        components.get(key) is not None for key in detail_keys
    ):
        explanation = f"Итог {_component_percent(final_score)}%: сохранённое совпадение для этой вакансии из таблицы matches."
        if components.get("rate_score") is not None:
            explanation += f" Ставка {_component_percent(components.get('rate_score'))}%."
        return explanation
    parts = [
        f"роль {_component_percent(components.get('primary_score'))}%",
        f"стек {_component_percent(components.get('stack_score'))}%",
        f"доп. навыки {_component_percent(components.get('secondary_score'))}%",
        f"грейд {_component_percent(components.get('grade_score'))}%",
        f"ставка {_component_percent(components.get('rate_score'))}%",
        f"локация {_component_percent(components.get('location_score'))}%",
        f"семантика {_component_percent(components.get('semantic_score'))}%",
    ]
    overlap = _clean_list(components.get("stack_overlap") or [])
    explanation = f"Итог {_component_percent(final_score)}%: " + ", ".join(parts)
    if components.get("stored_match_score") is not None:
        explanation += f". Найдено сохранённое совпадение: {_component_percent(components.get('stored_match_score'))}%"
    if overlap:
        explanation += ". Совпало: " + ", ".join(overlap[:8])
    return explanation


def _matched_profile_label(query_entity: dict[str, Any], profile: dict[str, Any] | None) -> str | None:
    if profile:
        label = str(profile.get("role") or profile.get("id") or "").strip()
        if label:
            return label
    role = str(query_entity.get("role") or "").strip()
    if role and len(role) <= 120:
        return role
    stack = _clean_list(query_entity.get("stack") or [])
    return stack[0][:120] if stack else None


def _is_own_bench_hit(hit: dict[str, Any]) -> bool:
    return bool(hit.get("is_own_bench_source"))


_MANUAL_FALLBACK_STOP_WORDS = {
    "and",
    "the",
    "with",
    "for",
    "developer",
    "engineer",
    "разработчик",
    "разработчика",
    "инженер",
    "специалист",
    "middle",
    "senior",
    "junior",
    "lead",
    "ставка",
    "бюджет",
    "руб",
    "rub",
}


def _manual_match_tokens(*values: Any) -> set[str]:
    text_value = " ".join(str(value or "") for value in values if value is not None).casefold()
    tokens = set(re.findall(r"[a-zа-яё0-9+#.]{2,}", text_value, flags=re.IGNORECASE))
    return {token for token in tokens if token not in _MANUAL_FALLBACK_STOP_WORDS}


def _manual_numeric_rate(*values: Any) -> float | None:
    for value in values:
        if value in (None, ""):
            continue
        if isinstance(value, (int, float)):
            return float(value)
        match = re.search(r"\d+(?:[.,]\d+)?", str(value))
        if match:
            return float(match.group(0).replace(",", "."))
    return None


def _manual_vacancy_allows_rate(hit: dict[str, Any], rate: int | None) -> bool:
    if rate is None:
        return True
    vacancy_rate = _manual_numeric_rate(hit.get("rate_max"), hit.get("rate_min"))
    return vacancy_rate is not None and vacancy_rate >= float(rate)


def _fallback_rank_vacancy_hits(
    query_entity: dict[str, Any],
    hits: list[dict[str, Any]],
    *,
    limit: int,
    rate: int | None,
) -> list[dict[str, Any]]:
    query_stack = _clean_list(query_entity.get("stack") or [])
    query_tokens = _manual_match_tokens(
        query_entity.get("role"),
        query_entity.get("description"),
        query_entity.get("original_text"),
        " ".join(query_stack),
    )
    if not query_tokens:
        return []

    ranked: list[dict[str, Any]] = []
    for hit in hits:
        if not _manual_vacancy_allows_rate(hit, rate):
            continue
        hit_stack = _clean_list(hit.get("stack") or [])
        hit_tokens = _manual_match_tokens(
            hit.get("role"),
            hit.get("description"),
            hit.get("original_text"),
            " ".join(hit_stack),
        )
        overlap = sorted(query_tokens & hit_tokens)
        if not overlap:
            continue

        role_tokens = _manual_match_tokens(query_entity.get("role"))
        hit_role_tokens = _manual_match_tokens(hit.get("role"))
        role_overlap = role_tokens & hit_role_tokens
        stack_score = min(1.0, len(overlap) / max(1, min(len(query_tokens), 6)))
        primary_score = 1.0 if role_overlap else min(0.75, stack_score)
        rate_score = 1.0 if rate is None else 0.85
        final_score = min(0.89, 0.35 + primary_score * 0.25 + stack_score * 0.30 + rate_score * 0.10)

        candidate = dict(hit)
        candidate["sim"] = final_score
        candidate["score_components"] = {
            "final_score": final_score,
            "primary_score": primary_score,
            "stack_score": stack_score,
            "secondary_score": 0.0,
            "grade_score": 0.0,
            "rate_score": rate_score,
            "location_score": 0.0,
            "semantic_score": 0.0,
            "stack_overlap": overlap[:12],
        }
        ranked.append(candidate)

    ranked.sort(key=lambda item: (float(item.get("sim") or 0.0), _manual_numeric_rate(item.get("rate_max"), item.get("rate_min")) or 0.0), reverse=True)
    return ranked[:limit]


def _merge_manual_specialist_hits(*groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    merged: list[dict[str, Any]] = []
    seen: set[str] = set()
    for group in groups:
        for hit in group or []:
            key = str(hit.get("id") or "").strip()
            if not key or key in seen:
                continue
            seen.add(key)
            merged.append(hit)
    return merged


def _call_manual_lookup(func, *args: Any, candidate_limit: int, **kwargs: Any) -> Any:
    try:
        return func(*args, candidate_limit=candidate_limit, **kwargs)
    except TypeError as exc:
        if "candidate_limit" not in str(exc):
            raise
        return func(*args, **kwargs)


def _manual_specialist_pool_terms(query_entity: dict[str, Any], text_value: str) -> list[str]:
    role_tokens = _manual_match_tokens(query_entity.get("role"))
    stack_tokens = _manual_match_tokens(" ".join(_clean_list(query_entity.get("stack") or [])))
    text_tokens = _manual_match_tokens(text_value)
    prioritized = [
        *sorted(role_tokens, key=lambda token: (-len(token), token)),
        *sorted(stack_tokens, key=lambda token: (-len(token), token)),
        *sorted(text_tokens, key=lambda token: (-len(token), token)),
    ]
    result: list[str] = []
    seen: set[str] = set()
    for token in prioritized:
        clean_token = str(token or "").strip().casefold()
        if len(clean_token) < 3 or clean_token in seen:
            continue
        seen.add(clean_token)
        result.append(clean_token)
        if len(result) >= 14:
            break
    return result


def _quick_manual_specialist_pool(
    engine,
    query_entity: dict[str, Any],
    text_value: str,
    *,
    own_bench_url: str | None = None,
    limit: int = 160,
) -> list[dict[str, Any]]:
    terms = _manual_specialist_pool_terms(query_entity, text_value)
    own_bench_condition = matching_use_cases._own_bench_specialist_condition_sql(include_own_url=True)
    term_conditions: list[str] = []
    params: dict[str, Any] = {
        "own_url": (own_bench_url or "").strip(),
        "limit": max(20, min(int(limit or 160), 500)),
    }
    for index, term in enumerate(terms):
        param_name = f"term_{index}"
        params[param_name] = f"%{term}%"
        term_conditions.append(
            f"""
            LOWER(CONCAT_WS(' ',
              COALESCE(s.role, ''),
              COALESCE(s.stack::text, ''),
              COALESCE(s.description, ''),
              COALESCE(s.original_text, '')
            )) LIKE :{param_name}
            """
        )
    search_filter = "AND (" + "\nOR ".join(term_conditions) + ")" if term_conditions else ""
    sql = text(
        f"""
        SELECT
          s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
          0.0 AS sim,
          src.url,
          src.source_display,
          COALESCE(src.source_meta, '{{}}') AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM specialists s
        LEFT JOIN LATERAL (
          SELECT
            COALESCE(external_url, message_url) AS url,
            COALESCE(source_meta ->> 'source_display', message_url) AS source_display,
            source_meta::text AS source_meta
          FROM sources
          WHERE entity_type='specialist' AND entity_id=s.id
          ORDER BY created_at DESC
          LIMIT 1
        ) src ON TRUE
        WHERE COALESCE(s.status, 'active') <> 'hidden'
          AND {matching_use_cases._specialist_has_cv_sql("s")}
          AND NULLIF(BTRIM(COALESCE(s.role, '')), '') IS NOT NULL
          AND LOWER(BTRIM(COALESCE(s.role, ''))) NOT IN ('unknown', 'none', 'null', 'n/a', '-', '—', 'вЂ”', 'РІР‚вЂќ')
          AND LOWER(BTRIM(COALESCE(s.role, ''))) NOT LIKE 'external source kind:%'
          AND NOT (LOWER(BTRIM(COALESCE(s.role, ''))) LIKE '%external source%' AND LOWER(BTRIM(COALESCE(s.role, ''))) LIKE '%google_sheet%')
          {search_filter}
        ORDER BY
          {matching_use_cases._own_bench_first_order_sql(own_bench_condition)},
          COALESCE(s.updated_at, s.created_at) DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, params).mappings().all()

    if not rows and search_filter:
        params_without_terms = {"own_url": params["own_url"], "limit": params["limit"]}
        fallback_sql = text(
            f"""
            SELECT
              s.id, s.role, s.stack::text AS stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location, s.description, s.original_text, s.is_internal,
              0.0 AS sim,
              src.url,
              src.source_display,
              COALESCE(src.source_meta, '{{}}') AS source_meta,
              {own_bench_condition} AS is_own_bench_source
            FROM specialists s
            LEFT JOIN LATERAL (
              SELECT
                COALESCE(external_url, message_url) AS url,
                COALESCE(source_meta ->> 'source_display', message_url) AS source_display,
                source_meta::text AS source_meta
              FROM sources
              WHERE entity_type='specialist' AND entity_id=s.id
              ORDER BY created_at DESC
              LIMIT 1
            ) src ON TRUE
            WHERE COALESCE(s.status, 'active') <> 'hidden'
              AND {matching_use_cases._specialist_has_cv_sql("s")}
              AND NULLIF(BTRIM(COALESCE(s.role, '')), '') IS NOT NULL
              AND LOWER(BTRIM(COALESCE(s.role, ''))) NOT IN ('unknown', 'none', 'null', 'n/a', '-', '—', 'вЂ”', 'РІР‚вЂќ')
              AND LOWER(BTRIM(COALESCE(s.role, ''))) NOT LIKE 'external source kind:%'
              AND NOT (LOWER(BTRIM(COALESCE(s.role, ''))) LIKE '%external source%' AND LOWER(BTRIM(COALESCE(s.role, ''))) LIKE '%google_sheet%')
            ORDER BY
              {matching_use_cases._own_bench_first_order_sql(own_bench_condition)},
              COALESCE(s.updated_at, s.created_at) DESC
            LIMIT :limit
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(fallback_sql, params_without_terms).mappings().all()

    return matching_use_cases.prefer_own_bench_hits(
        matching_use_cases._attach_partner_rate_margin(
            engine,
            [
                matching_use_cases._hydrate_match_entity(dict(row), entity_type="specialist")
                for row in rows
            ],
        )
    )


def _extract_manual_specialist_card_details(hit: dict[str, Any]) -> dict[str, str]:
    source_display = repair_mojibake_text(hit.get("source_display")) or str(hit.get("source_display") or "").strip()
    original_text = repair_mojibake_text(hit.get("original_text")) or str(hit.get("original_text") or "").strip()
    source_meta = hit.get("source_meta") or {}
    raw_name = (
        _extract_manual_label(original_text, ["Имя", "Name", "Column 1"])
        or _source_meta_candidate_name(source_meta)
        or _extract_manual_label(source_display.replace("; ", "\n"), ["Специалист", "Кандидат", "Имя"])
    )
    name = raw_name if _is_grounded_manual_name(raw_name, original_text, hit.get("description")) else ""
>>>>>>> gitlab-backend/master
    location = (
        _extract_manual_label(original_text, ["Локация", "Location", "Город", "City"])
        or _clean_text(hit.get("location"))
    )
    sheet = (
        _extract_manual_label(source_display.replace("; ", "\n"), ["Лист", "Sheet"])
        or _extract_manual_label(source_display.replace("; ", "\n"), ["Таблица", "Table"])
    )
    row = (
        _extract_manual_label(original_text, ["Row"])
        or _extract_manual_label(source_display.replace("; ", "\n"), ["Строка", "Row"])
    )
    index = _extract_manual_label(source_display.replace("; ", "\n"), ["Индекс", "Index"])
    identity_parts = [part for part in [name, location] if part and part != "—"]
    reference_parts: list[str] = []
    if sheet:
        reference_parts.append(f"Лист: {sheet}")
    if row:
        reference_parts.append(f"Строка: {row}")
    elif index:
        reference_parts.append(f"Позиция: {index}")
    return {
        "display_name": _clean_text(name),
        "identity_hint": _clean_text(" · ".join(identity_parts)),
        "reference": _clean_text(" · ".join(reference_parts)),
    }


def _pick_manual_specialist_source_url(hit: dict[str, Any]) -> str | None:
    source_meta = hit.get("source_meta") or {}
    if not isinstance(source_meta, dict):
        source_meta = {}
    structured = source_meta.get("structured_fields") or {}
    row_map = source_meta.get("row_map") or {}
    if not isinstance(structured, dict):
        structured = {}
    if not isinstance(row_map, dict):
        row_map = {}
    for value in (
        structured.get("resume_url"),
        row_map.get("resume_url"),
        hit.get("specialist_live_resume_url"),
        hit.get("url"),
        hit.get("source_url"),
    ):
        text_value = str(value or "").strip()
        if text_value:
            return text_value
    return None


def _manual_item_from_specialist(hit: dict[str, Any], *, source_bucket: str, source_bucket_label: str) -> dict[str, Any]:
    components = hit.get("score_components") or {}
    details = _extract_manual_specialist_card_details(hit)
    return {
        "id": str(hit.get("id") or ""),
        "title": _clean_text(hit.get("role"), "Unknown"),
        "display_name": details["display_name"] or None,
        "role_label": _clean_text(hit.get("role"), "Unknown"),
        "subtitle": " • ".join(part for part in [_clean_text(hit.get("grade")), _clean_text(hit.get("location"))] if part) or None,
        "meta": _format_rate(hit),
        "source_url": _pick_manual_specialist_source_url(hit),
        "identity_hint": details["identity_hint"] or None,
        "reference": details["reference"] or None,
        "tags": _clean_list(hit.get("stack") or []),
        "overlap": _clean_list(components.get("stack_overlap") or []),
        "score": max(0, min(100, round(float(hit.get("sim") or 0.0) * 100))),
<<<<<<< HEAD
=======
        "score_explanation": _score_explanation(hit),
        "score_components": _api_score_components(components),
>>>>>>> gitlab-backend/master
        "kind_label": "Бенч",
        "source_bucket": source_bucket,
        "source_bucket_label": _clean_text(source_bucket_label),
    }


def _manual_item_from_vacancy(hit: dict[str, Any]) -> dict[str, Any]:
    components = hit.get("score_components") or {}
    return {
        "id": str(hit.get("id") or ""),
        "title": _clean_text(hit.get("role"), "Unknown"),
        "display_name": None,
        "role_label": None,
        "subtitle": " • ".join(part for part in [_clean_text(hit.get("grade")), _clean_text(hit.get("location"))] if part) or None,
        "meta": _format_rate(hit),
        "source_url": str(hit.get("url") or hit.get("source_url") or "").strip() or None,
        "identity_hint": None,
        "reference": None,
        "tags": _clean_list(hit.get("stack") or []),
        "overlap": _clean_list(components.get("stack_overlap") or []),
        "score": max(0, min(100, round(float(hit.get("sim") or 0.0) * 100))),
<<<<<<< HEAD
=======
        "score_explanation": _score_explanation(hit),
        "score_components": _api_score_components(components),
>>>>>>> gitlab-backend/master
        "kind_label": "Вакансия",
        "source_bucket": None,
        "source_bucket_label": None,
    }


<<<<<<< HEAD
def preview_manual_matches(engine, *, mode: str, text_value: str, limit: int = 10, rate: int | None = None) -> dict[str, Any]:
    query_entity, profile = matching_use_cases.build_manual_query_entity(text_value, mode=mode, rate_value=rate)
    matched_profile = str(profile.get("role") or "").strip() if profile else None

    if mode == "vacancy":
        title = "Топ-10 специалистов под вакансию"
        if not profile:
            return {
                "mode": mode,
                "title": title,
                "description": "Совпадений нет. Профиль вакансии не удалось определить по сохранённой карте соответствий.",
=======
def _rank_manual_specialist_hits(
    query_entity: dict[str, Any],
    hits: list[dict[str, Any]],
    *,
    limit: int,
    rate: int | None = None,
) -> list[dict[str, Any]]:
    ranked_hits, _ = matching_use_cases.rank_specialist_hits(query_entity, hits)
    filtered = [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
    if rate is not None:
        filtered = [hit for hit in filtered if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
    if filtered:
        return matching_use_cases.prefer_own_bench_hits(filtered)
    if ranked_hits:
        return matching_use_cases.prefer_own_bench_hits(ranked_hits)

    scored: list[dict[str, Any]] = []
    for hit in hits:
        components = matching_use_cases._match_display_score_components(
            query_entity,
            hit,
            stored_score=float(hit.get("sim") or 0.0),
        )
        if rate is not None and float(components.get("rate_score") or 0.0) <= 0.0:
            continue
        primary_score = float(components.get("primary_score") or 0.0)
        stack_score = float(components.get("stack_score") or 0.0)
        if primary_score <= 0 and stack_score <= 0:
            continue
        candidate = dict(hit)
        candidate["sim"] = matching_use_cases._final_business_score(
            primary_score=primary_score,
            stack_score=stack_score,
            secondary_score=float(components.get("secondary_score") or 0.0),
            grade_score=float(components.get("grade_score") or 0.0),
            rate_score=float(components.get("rate_score") or 0.0),
            location_score=float(components.get("location_score") or 0.0),
            semantic_score=float(components.get("semantic_score") or 0.0),
        )
        candidate["score_components"] = components
        scored.append(candidate)
    scored.sort(
        key=lambda item: (
            matching_use_cases._source_priority(item),
            float(item.get("sim") or 0.0),
        ),
        reverse=True,
    )
    return matching_use_cases.prefer_own_bench_hits(scored[: max(limit * 2, limit)])


def preview_manual_matches(engine, *, mode: str, text_value: str, limit: int = 10, rate: int | None = None, vacancy_id: str | None = None) -> dict[str, Any]:
    if not str(text_value or "").strip():
        if mode == "vacancy":
            return {
                "mode": mode,
                "title": "Топ-10 специалистов под вакансию",
                "description": "Нет текста для анализа: вставьте текст вакансии, чтобы ручной прогон использовал активный бенч и сохранённые совпадения.",
>>>>>>> gitlab-backend/master
                "matched_profile": None,
                "items": [],
                "sections": [
                    {"id": "own", "title": "Наш бенч", "empty_text": "Нет специалиста", "items": []},
                    {"id": "partner", "title": "Партнёрский бенч", "empty_text": "Нет специалиста", "items": []},
                ],
            }
<<<<<<< HEAD

        all_hits = matching_use_cases.list_active_specialists_for_matching(engine, own_bench_url=_resolve_own_bench_url(engine))
        ranked_hits, _ = matching_use_cases.rank_specialist_hits(query_entity, all_hits)
        filtered = [hit for hit in ranked_hits if float(hit.get("sim") or 0.0) >= matching_use_cases.MATCH_THRESHOLD]
        if rate is not None:
            filtered = [hit for hit in filtered if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
        own_hits = [hit for hit in filtered if bool(hit.get("is_own_bench_source"))][:limit]
        partner_hits = [hit for hit in filtered if not bool(hit.get("is_own_bench_source"))][:limit]
        own_items = [_manual_item_from_specialist(hit, source_bucket="own", source_bucket_label="Наш бенч") for hit in own_hits]
        partner_items = [_manual_item_from_specialist(hit, source_bucket="partner", source_bucket_label="Партнёрский бенч") for hit in partner_hits]
        return {
            "mode": mode,
            "title": title,
            "description": "Сначала показан наш бенч, затем партнёрский. Если точного совпадения нет, раздел остаётся пустым.",
=======
        return {
            "mode": mode,
            "title": "Топ-10 вакансий для специалиста",
            "description": "Нет текста для анализа: вставьте описание специалиста, чтобы ручной прогон использовал активные вакансии.",
            "matched_profile": None,
            "items": [],
            "sections": [{"id": "vacancies", "title": "Вакансии", "empty_text": "Совпадений нет", "items": []}],
        }

    own_bench_url = _resolve_own_bench_url(engine)
    matched_vacancy = None
    matched_specialist = None
    effective_mode = mode
    if vacancy_id:
        matched_vacancy = get_vacancy(engine, vacancy_id)
        if matched_vacancy:
            effective_mode = "vacancy"
    if mode == "vacancy":
        if not matched_vacancy:
            matched_vacancy = _call_manual_lookup(
                matching_use_cases.find_active_vacancy_for_manual_text,
                engine,
                text_value,
                candidate_limit=120,
            )
        if not matched_vacancy:
            matched_specialist = None
    else:
        matched_specialist = _call_manual_lookup(
            matching_use_cases.find_active_specialist_for_manual_text,
            engine,
            text_value,
            candidate_limit=500,
            own_bench_url=own_bench_url,
        )
        if not matched_specialist:
            matched_vacancy = _call_manual_lookup(
                matching_use_cases.find_active_vacancy_for_manual_text,
                engine,
                text_value,
                candidate_limit=300,
            )
            if matched_vacancy:
                effective_mode = "vacancy"

    query_entity, profile = matching_use_cases.build_manual_query_entity(text_value, mode=effective_mode, rate_value=rate)
    matched_profile = _matched_profile_label(query_entity, profile)

    if effective_mode == "vacancy":
        title = "Топ-10 специалистов под вакансию"
        if matched_vacancy:
            query_entity = matched_vacancy
            if rate is not None:
                query_entity = {**matched_vacancy, "rate_min": int(rate), "rate_max": int(rate)}
            matched_profile = _matched_profile_label(query_entity, None)
            stored_hits = matching_use_cases.list_stored_specialist_matches_for_vacancy(
                engine,
                query_entity,
                limit=max(limit * 10, 100),
                own_bench_url=own_bench_url,
            )
            stored_hits = _merge_manual_specialist_hits(
                matching_use_cases.list_stored_specialist_matches_for_vacancy(
                    engine,
                    query_entity,
                    limit=limit,
                    own_bench_url=own_bench_url,
                    source_scope="own",
                ),
                matching_use_cases.list_stored_specialist_matches_for_vacancy(
                    engine,
                    query_entity,
                    limit=limit,
                    own_bench_url=own_bench_url,
                    source_scope="partner",
                ),
                stored_hits,
            )
            if rate is not None:
                stored_hits = [hit for hit in stored_hits if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
            if stored_hits:
                own_hits = [hit for hit in stored_hits if _is_own_bench_hit(hit)][:limit]
                partner_hits = [hit for hit in stored_hits if not _is_own_bench_hit(hit)][:limit]
                own_items = [_manual_item_from_specialist(hit, source_bucket="own", source_bucket_label="Наш бенч") for hit in own_hits]
                partner_items = [_manual_item_from_specialist(hit, source_bucket="partner", source_bucket_label="Партнёрский бенч") for hit in partner_hits]
                return {
                    "mode": effective_mode,
                    "title": title,
                    "description": "Текст распознан как сохранённая вакансия, поэтому ручной прогон показывает сохранённые совпадения из таблицы matches. Процент совпадает с экраном совпадений.",
                    "matched_profile": matched_profile,
                    "items": [*own_items, *partner_items],
                    "sections": [
                        {"id": "own", "title": "Наш бенч", "empty_text": "Нет специалиста", "items": own_items},
                        {"id": "partner", "title": "Партнёрский бенч", "empty_text": "Нет специалиста", "items": partner_items},
                    ],
                }
        all_hits = _quick_manual_specialist_pool(
            engine,
            query_entity,
            text_value,
            own_bench_url=own_bench_url,
            limit=max(limit * 24, 160),
        )
        filtered = _rank_manual_specialist_hits(query_entity, all_hits, limit=limit, rate=rate)
        persist_id = str((query_entity or {}).get("id") or vacancy_id or "").strip()
        persist_hits = [hit for hit in filtered if str(hit.get("id") or "").strip()][: max(limit * 2, 20)]
        if persist_id and persist_hits:
            try:
                matching_use_cases.upsert_matches(engine, persist_id, persist_hits)
            except Exception:
                log.exception("Failed to persist manual-run matches vacancy_id=%s", persist_id)
        own_hits = [hit for hit in filtered if _is_own_bench_hit(hit)][:limit]
        partner_hits = [hit for hit in filtered if not _is_own_bench_hit(hit)][:limit]
        own_items = [_manual_item_from_specialist(hit, source_bucket="own", source_bucket_label="Наш бенч") for hit in own_hits]
        partner_items = [_manual_item_from_specialist(hit, source_bucket="partner", source_bucket_label="Партнёрский бенч") for hit in partner_hits]
        return {
            "mode": effective_mode,
            "title": title,
            "description": "Ручной прогон использует те же активные записи и бизнес-ранжирование, что и экран совпадений. Процент считается из роли, стека, грейда, ставки, локации и семантики.",
>>>>>>> gitlab-backend/master
            "matched_profile": matched_profile,
            "items": [*own_items, *partner_items],
            "sections": [
                {"id": "own", "title": "Наш бенч", "empty_text": "Нет специалиста", "items": own_items},
                {"id": "partner", "title": "Партнёрский бенч", "empty_text": "Нет специалиста", "items": partner_items},
            ],
        }

    title = "Топ-10 вакансий для специалиста"
<<<<<<< HEAD
    if not profile:
        return {
            "mode": mode,
            "title": title,
            "description": "Совпадений нет. Профиль специалиста не удалось определить по сохранённой карте соответствий.",
            "matched_profile": None,
            "items": [],
            "sections": [{"id": "vacancies", "title": "Вакансии", "empty_text": "Совпадений нет", "items": []}],
        }

    all_hits = matching_use_cases.list_active_vacancies_for_matching(engine)
    ranked_hits = matching_use_cases.rank_vacancy_hits(query_entity, all_hits)
    filtered = [hit for hit in ranked_hits if float(hit.get("sim") or 0.0) >= matching_use_cases.MATCH_THRESHOLD]
    if rate is not None:
        filtered = [hit for hit in filtered if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
    filtered = filtered[:limit]
    items = [_manual_item_from_vacancy(hit) for hit in filtered]
    return {
        "mode": mode,
        "title": title,
        "description": "Показаны только точные совпадения по сохранённой карте соответствий.",
=======
    if matched_specialist:
        query_entity = matched_specialist
        if rate is not None:
            query_entity = {**matched_specialist, "rate_min": int(rate), "rate_max": int(rate)}
        matched_profile = _matched_profile_label(query_entity, None)
        stored_hits = matching_use_cases.list_stored_vacancy_matches_for_specialist(
            engine,
            query_entity,
            limit=max(limit * 10, 100),
        )
        if rate is not None:
            stored_hits = [hit for hit in stored_hits if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
        stored_hits = stored_hits[:limit]
        if stored_hits:
            items = [_manual_item_from_vacancy(hit) for hit in stored_hits]
            return {
                "mode": effective_mode,
                "title": title,
                "description": "Текст распознан как сохранённый специалист, поэтому ручной прогон показывает сохранённые совпадения из таблицы matches. Процент совпадает с экраном совпадений.",
                "matched_profile": matched_profile,
                "items": items,
                "sections": [{"id": "vacancies", "title": "Вакансии", "empty_text": "Совпадений нет", "items": items}],
            }

    all_hits = matching_use_cases.list_active_vacancies_for_matching(engine)
    ranked_hits = matching_use_cases.rank_vacancy_hits(query_entity, all_hits)
    filtered = [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
    if rate is not None:
        filtered = [hit for hit in filtered if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
    if not filtered:
        filtered = _fallback_rank_vacancy_hits(query_entity, all_hits, limit=limit, rate=rate)
    filtered = filtered[:limit]
    items = [_manual_item_from_vacancy(hit) for hit in filtered]
    return {
        "mode": effective_mode,
        "title": title,
        "description": "Ручной прогон использует те же активные вакансии и бизнес-ранжирование, что и экран совпадений. Процент считается из роли, стека, грейда, ставки, локации и семантики.",
>>>>>>> gitlab-backend/master
        "matched_profile": matched_profile,
        "items": items,
        "sections": [{"id": "vacancies", "title": "Вакансии", "empty_text": "Совпадений нет", "items": items}],
    }
