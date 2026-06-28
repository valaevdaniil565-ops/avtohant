from __future__ import annotations

import json
import re
from typing import Any, Optional

from sqlalchemy import text

from app.db.repo import build_search_text
from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import load_role_dictionary, map_role
from app.services.app_settings import OWN_BENCH_DEFAULT_URL, OWN_BENCH_SOURCE_URL_KEY, get_effective_setting, get_setting
from app.use_cases import matching as matching_use_cases

_MOJIBAKE_RE = re.compile(r"[ÐÑ�]|вЂ|[Ѐ-ЏЌќѓµ¶°·№‚“”]")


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
    if len(first_line) <= 1:
        return ""
    return first_line[:160].strip()


def _extract_labeled_value(text_value: Any, labels: list[str]) -> str:
    raw = _clean_text(text_value)
    if not raw:
        return ""
    pattern = re.compile(rf"(?im)^(?:{'|'.join(re.escape(label) for label in labels)})\s*:\s*(.+?)\s*$")
    match = pattern.search(raw)
    if not match:
        return ""
    return _clean_text(match.group(1))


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
    source_meta = _parse_json_object(row.get("source_meta"))
    meta_views = _source_meta_views(source_meta)
    row_map = source_meta.get("row_map") or {}
    if not isinstance(row_map, dict):
        row_map = {}
    structured = source_meta.get("structured_fields") or {}
    if not isinstance(structured, dict):
        structured = {}
    stack_values = _parse_json_list(row.get("stack")) or _parse_stack_values(structured.get("stack")) or _parse_stack_values(row_map.get("stack")) or _parse_stack_values(structured.get("tech_stack")) or _parse_stack_values(row_map.get("tech_stack")) or _parse_stack_values(structured.get("skills")) or _parse_stack_values(row_map.get("skills")) or []
    original_text = _clean_text(row.get("original_text"))
    extracted_role = _extract_labeled_value(original_text, ["Роль", "Role"])
    extracted_location = _extract_labeled_value(original_text, ["Локация", "Location", "Город", "City"])
    extracted_grade = _extract_labeled_value(original_text, ["Грейд", "Grade", "Уровень", "Level"])
    extracted_stack_values = _parse_stack_values(_extract_labeled_value(original_text, ["Стек", "Stack", "Технологии", "Skills"]))

    row = {
        **row,
        "source_meta": source_meta,
        "stack": _clean_list(stack_values) or extracted_stack_values,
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
        "grade": normalize_grade(_clean_text(row.get("grade")) or extracted_grade or _clean_text(structured.get("grade")) or _clean_text(row_map.get("grade")) or _clean_text(next((view.get("grade") for view in meta_views if isinstance(view, dict) and view.get("grade")), ""))),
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
        role=row.get("role"),
        description=row.get("description") or row.get("original_text"),
        stack=row.get("stack") or [],
    )
    return {**row, **mapped}


UNMAPPED_SPECIALIST_ROLE_LABEL = "Роль не определена"
_INVALID_SPECIALIST_ROLE_VALUES = {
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


def _normalize_specialist_role_for_display(item: dict[str, Any]) -> dict[str, Any] | None:
    canonical_role = _clean_text(item.get("canonical_role"))
    normalized_role = _normalize_noise_text(canonical_role)
    if item.get("role_mapped") and canonical_role and normalized_role not in _INVALID_SPECIALIST_ROLE_VALUES:
        return {
            **item,
            "role": canonical_role,
            "canonical_role": canonical_role,
        }

    return None


def _normalize_vacancy_role_for_display(item: dict[str, Any]) -> dict[str, Any] | None:
    canonical_role = _clean_text(item.get("canonical_role"))
    normalized_role = _normalize_noise_text(canonical_role)
    if item.get("role_mapped") and canonical_role and normalized_role not in _INVALID_SPECIALIST_ROLE_VALUES:
        return {
            **item,
            "role": canonical_role,
            "canonical_role": canonical_role,
        }
    return None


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
}


def _has_http_url(value: Any) -> bool:
    return bool(re.search(r"https?://", str(value or ""), flags=re.IGNORECASE))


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


def _looks_like_invalid_specialist_name(value: Any) -> bool:
    text_value = _clean_text(value)
    normalized = _normalize_noise_text(text_value)
    if not normalized or normalized in _INVALID_SPECIALIST_NAME_VALUES:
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
        _extract_labeled_value(item.get("original_text"), ["\u0418\u043c\u044f", "Name", "Contact"]),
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
            ]
        )
    for candidate in candidates:
        text_value = _clean_text(candidate)
        if text_value and not _looks_like_invalid_specialist_name(text_value):
            return text_value
    return ""


def _has_valid_specialist_identity(item: dict[str, Any]) -> bool:
    return bool(_specialist_display_name(item))


def _format_rate_value(rate_min: Any, rate_max: Any, currency: Any) -> str | None:
    cur = _clean_text(currency, "RUB")
    if rate_min and rate_max:
        return f"{rate_min}-{rate_max} {cur}".strip()
    if rate_max:
        return f"до {rate_max} {cur}".strip()
    if rate_min:
        return f"от {rate_min} {cur}".strip()
    return None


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
    if normalized_role in _NOISE_VACANCY_TITLES:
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
    if include_company:
        extra_cols.append("e.company")
        extra_cols.append("e.is_strategic")
        extra_cols.append("e.close_reason")
        extra_cols.append("e.closed_at")
    if include_internal:
        extra_cols.append("e.is_internal")
        extra_cols.append("e.hired_at")
    extra_sql = ",\n          ".join(extra_cols)
    if extra_sql:
        extra_sql = ",\n          " + extra_sql
    return f"""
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
          e.description,
          e.original_text,
          e.status,
          e.created_at,
          e.updated_at,
          e.expires_at,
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
            SELECT COALESCE(
              s.message_url,
              s.external_url,
              s.source_meta ->> 'source_url',
              s.source_meta ->> 'external_url'
            )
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
        + f"""
        WHERE e.status <> 'hidden'
          AND {matching_use_cases._active_vacancy_filter_sql("e")}
        ORDER BY e.updated_at DESC
        LIMIT :limit OFFSET :offset
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "vacancy", "limit": limit, "offset": offset}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    normalized_items = [
        _normalize_vacancy_role_for_display(item)
        for item in items
        if _has_vacancy_source_link(item) and not _looks_like_noise_vacancy(item)
    ]
    return [item for item in normalized_items if item is not None]


def count_vacancies(engine) -> int:
    query = text(
        _entity_select("vacancies", include_company=True)
        + f"""
        WHERE e.status <> 'hidden'
          AND {matching_use_cases._active_vacancy_filter_sql("e")}
        ORDER BY e.updated_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "vacancy"}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    normalized_items = [
        _normalize_vacancy_role_for_display(item)
        for item in items
        if _has_vacancy_source_link(item) and not _looks_like_noise_vacancy(item)
    ]
    return len([item for item in normalized_items if item is not None])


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
    if not row:
        return None
    item = _map_entity_role(engine, dict(row))
    if not _has_vacancy_source_link(item) or _looks_like_noise_vacancy(item):
        return None
    return _normalize_vacancy_role_for_display(item)


def list_specialists(engine, *, limit: int = 50, offset: int = 0, bench_scope: str = "all") -> list[dict[str, Any]]:
    scope_sql = ""
    status_sql = f"WHERE {matching_use_cases._visible_specialist_filter_sql('e')}"
    own_url = _resolve_own_bench_url(engine)
    own_condition = matching_use_cases._own_bench_specialist_condition_sql(include_own_url=True, specialist_alias="e")
    if bench_scope == "own":
        scope_sql = f"AND {own_condition}"
    elif bench_scope == "partner":
        scope_sql = f"AND NOT {own_condition}"
    query = text(
        _entity_select("specialists", include_internal=True)
        + f"""
        {status_sql}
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
        rows = connection.execute(query, {"entity_type": "specialist", "limit": limit, "offset": offset, "own_url": own_url}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    normalized_items = [
        _normalize_specialist_role_for_display(item)
        for item in items
        if _has_valid_specialist_identity(item)
    ]
    return [item for item in normalized_items if item is not None]


def count_specialists(engine, *, bench_scope: str = "all") -> int:
    scope_sql = ""
    status_sql = f"WHERE {matching_use_cases._visible_specialist_filter_sql('e')}"
    own_url = _resolve_own_bench_url(engine)
    own_condition = matching_use_cases._own_bench_specialist_condition_sql(include_own_url=True, specialist_alias="e")
    if bench_scope == "own":
        scope_sql = f"AND {own_condition}"
    elif bench_scope == "partner":
        scope_sql = f"AND NOT {own_condition}"
    query = text(
        _entity_select("specialists", include_internal=True)
        + f"""
        {status_sql}
        """
        + f"""
        {scope_sql}
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"entity_type": "specialist", "own_url": own_url}).mappings().all()
    items = [_map_entity_role(engine, dict(row)) for row in rows]
    normalized_items = [
        _normalize_specialist_role_for_display(item)
        for item in items
        if _has_valid_specialist_identity(item)
    ]
    return len([item for item in normalized_items if item is not None])


def get_specialist(engine, specialist_id: str) -> dict[str, Any] | None:
    own_url = _resolve_own_bench_url(engine)
    query = text(
        _entity_select("specialists", include_internal=True)
        + f"""
        WHERE e.id = CAST(:entity_id AS uuid)
          AND {matching_use_cases._visible_specialist_filter_sql('e')}
        LIMIT 1
        """
    )
    with engine.begin() as connection:
        row = connection.execute(
            query,
            {"entity_type": "specialist", "entity_id": specialist_id, "own_url": own_url},
        ).mappings().first()
    if not row:
        return None
    item = _map_entity_role(engine, dict(row))
    if not _has_valid_specialist_identity(item):
        return None
    return _normalize_specialist_role_for_display(item)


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
            _entity_select("vacancies", include_company=True)
            + """
            ORDER BY e.updated_at DESC
            LIMIT :limit OFFSET :offset
            """
        )
        with engine.begin() as connection:
            rows = connection.execute(query, {"entity_type": "vacancy", "limit": limit, "offset": offset}).mappings().all()
        items = [_map_entity_role(engine, dict(row)) for row in rows]
        managed: list[dict[str, Any]] = []
        for item in items:
            managed.append(
                {
                    "id": str(item.get("id") or ""),
                    "entity_type": "vacancy",
                    "title": _clean_text(item.get("company")) or _clean_text(item.get("canonical_role")) or _clean_text(item.get("role")) or "—",
                    "role": _clean_text(item.get("role")) or "—",
                    "canonical_role": _clean_text(item.get("canonical_role")) or None,
                    "specialty_number": item.get("specialty_number"),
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
                "title": _clean_text(source_meta.get("source_person_name"))
                or _extract_manual_label(item.get("description"), ["Column 1", "Имя", "Name"])
                or _clean_text(item.get("canonical_role"))
                or _clean_text(item.get("role"))
                or "—",
                "role": _clean_text(item.get("role")) or "—",
                "canonical_role": _clean_text(item.get("canonical_role")) or None,
                "specialty_number": item.get("specialty_number"),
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
            "title": _clean_text(item.get("company")) or _clean_text(item.get("canonical_role")) or _clean_text(item.get("role")) or "—",
            "role": _clean_text(item.get("role")) or "—",
            "canonical_role": _clean_text(item.get("canonical_role")) or None,
            "specialty_number": item.get("specialty_number"),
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
        "title": _clean_text(source_meta.get("source_person_name"))
        or _extract_manual_label(item.get("description"), ["Column 1", "Имя", "Name"])
        or _clean_text(item.get("canonical_role"))
        or _clean_text(item.get("role"))
        or "—",
        "role": _clean_text(item.get("role")) or "—",
        "canonical_role": _clean_text(item.get("canonical_role")) or None,
        "specialty_number": item.get("specialty_number"),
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
    return get_effective_setting(engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL)


def get_vacancy_matches(engine, ollama, vacancy_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    vacancy = get_vacancy(engine, vacancy_id)
    if vacancy is None:
        return None, []
    query_emb = _parse_embedding_text(vacancy.get("embedding_text"))
    if not query_emb and ollama is not None:
        query_emb = ollama.embed(build_search_text(vacancy))
    hits = matching_use_cases.search_specialists(
        engine,
        query_emb,
        build_search_text(vacancy),
        limit,
        own_bench_url=_resolve_own_bench_url(engine),
        vector_dim=768,
        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
    )
    ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, hits)
    return vacancy, ranked_hits[:limit]


def get_specialist_matches(engine, ollama, specialist_id: str, *, limit: int = 20) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    specialist = get_specialist(engine, specialist_id)
    if specialist is None:
        return None, []
    query_emb = _parse_embedding_text(specialist.get("embedding_text"))
    if not query_emb and ollama is not None:
        query_emb = ollama.embed(build_search_text(specialist))
    hits = matching_use_cases.search_vacancies(
        engine,
        query_emb,
        build_search_text(specialist),
        limit,
        vector_dim=768,
        vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
    )
    ranked_hits = matching_use_cases.rank_vacancy_hits(specialist, hits)
    return specialist, ranked_hits[:limit]


def _format_rate(hit: dict[str, Any]) -> str:
    rate_min = hit.get("rate_min")
    rate_max = hit.get("rate_max")
    currency = _clean_text(hit.get("currency"))
    if rate_min and rate_max:
        return f"от {rate_min} до {rate_max} {currency}".strip()
    if rate_min:
        return f"от {rate_min} {currency}".strip()
    if rate_max:
        return f"до {rate_max} {currency}".strip()
    return "—"


def _extract_manual_label(text_value: Any, labels: list[str]) -> str:
    source = _repair_text_value(text_value) or str(text_value or "").strip()
    if not source:
        return ""
    for label in labels:
        pattern = re.compile(rf"(?im)^(?:{label})\s*[:\-]\s*(.+?)\s*$")
        match = pattern.search(source)
        if match:
            return str(match.group(1) or "").strip()
    return ""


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


def _extract_manual_specialist_card_details(hit: dict[str, Any]) -> dict[str, str]:
    source_display = _repair_text_value(hit.get("source_display")) or str(hit.get("source_display") or "").strip()
    original_text = _repair_text_value(hit.get("original_text")) or str(hit.get("original_text") or "").strip()
    source_meta = hit.get("source_meta") or {}
    raw_name = (
        _extract_manual_label(original_text, ["Имя", "Name", "Column 1"])
        or _source_meta_candidate_name(source_meta)
        or _extract_manual_label(source_display.replace("; ", "\n"), ["Специалист", "Кандидат", "Имя"])
    )
    name = raw_name if _is_grounded_manual_name(raw_name, original_text, hit.get("description")) else ""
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
        "score_explanation": _score_explanation(hit),
        "score_components": _api_score_components(components),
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
        "score_explanation": _score_explanation(hit),
        "score_components": _api_score_components(components),
        "kind_label": "Вакансия",
        "source_bucket": None,
        "source_bucket_label": None,
    }


def preview_manual_matches(engine, *, mode: str, text_value: str, limit: int = 10, rate: int | None = None) -> dict[str, Any]:
    if not str(text_value or "").strip():
        if mode == "vacancy":
            return {
                "mode": mode,
                "title": "Топ-10 специалистов под вакансию",
                "description": "Нет текста для анализа: вставьте текст вакансии, чтобы ручной прогон использовал активный бенч и сохранённые совпадения.",
                "matched_profile": None,
                "items": [],
                "sections": [
                    {"id": "own", "title": "Наш бенч", "empty_text": "Нет специалиста", "items": []},
                    {"id": "partner", "title": "Партнёрский бенч", "empty_text": "Нет специалиста", "items": []},
                ],
            }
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
    if mode == "vacancy":
        matched_vacancy = matching_use_cases.find_active_vacancy_for_manual_text(engine, text_value)
        if not matched_vacancy:
            matched_specialist = matching_use_cases.find_active_specialist_for_manual_text(
                engine,
                text_value,
                own_bench_url=own_bench_url,
            )
            if matched_specialist:
                effective_mode = "bench"
    else:
        matched_specialist = matching_use_cases.find_active_specialist_for_manual_text(
            engine,
            text_value,
            own_bench_url=own_bench_url,
        )
        if not matched_specialist:
            matched_vacancy = matching_use_cases.find_active_vacancy_for_manual_text(engine, text_value)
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
        all_hits = matching_use_cases.list_active_specialists_for_matching(engine, own_bench_url=own_bench_url)
        ranked_hits, _ = matching_use_cases.rank_specialist_hits(query_entity, all_hits)
        filtered = [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
        if rate is not None:
            filtered = [hit for hit in filtered if float((hit.get("score_components") or {}).get("rate_score") or 0.0) > 0.0]
        own_hits = [hit for hit in filtered if _is_own_bench_hit(hit)][:limit]
        partner_hits = [hit for hit in filtered if not _is_own_bench_hit(hit)][:limit]
        own_items = [_manual_item_from_specialist(hit, source_bucket="own", source_bucket_label="Наш бенч") for hit in own_hits]
        partner_items = [_manual_item_from_specialist(hit, source_bucket="partner", source_bucket_label="Партнёрский бенч") for hit in partner_hits]
        return {
            "mode": effective_mode,
            "title": title,
            "description": "Ручной прогон использует те же активные записи и бизнес-ранжирование, что и экран совпадений. Процент считается из роли, стека, грейда, ставки, локации и семантики.",
            "matched_profile": matched_profile,
            "items": [*own_items, *partner_items],
            "sections": [
                {"id": "own", "title": "Наш бенч", "empty_text": "Нет специалиста", "items": own_items},
                {"id": "partner", "title": "Партнёрский бенч", "empty_text": "Нет специалиста", "items": partner_items},
            ],
        }

    title = "Топ-10 вакансий для специалиста"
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
    filtered = filtered[:limit]
    items = [_manual_item_from_vacancy(hit) for hit in filtered]
    return {
        "mode": effective_mode,
        "title": title,
        "description": "Ручной прогон использует те же активные вакансии и бизнес-ранжирование, что и экран совпадений. Процент считается из роли, стека, грейда, ставки, локации и семантики.",
        "matched_profile": matched_profile,
        "items": items,
        "sections": [{"id": "vacancies", "title": "Вакансии", "empty_text": "Совпадений нет", "items": items}],
    }
