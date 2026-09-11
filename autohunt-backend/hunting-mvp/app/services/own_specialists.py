from __future__ import annotations

import asyncio
import hashlib
<<<<<<< HEAD
=======
import inspect
>>>>>>> gitlab-backend/master
import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

from app.db.repo import VECTOR_DIM, build_search_text, generate_synthetic_id
from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
from app.llm.pre_classifier import normalize_short_bench_line
from app.llm.prompts import SPECIALIST_EXTRACTION_PROMPT_V2
from app.pipeline import build_fallback_specialist_item, preprocess_for_llm
<<<<<<< HEAD
from app.services.availability import resolve_specialist_is_available
=======
from app.services.app_settings import (
    canonicalize_own_bench_source_url,
    is_known_own_bench_source_url,
    own_bench_source_url_variants,
)
from app.services.availability import resolve_specialist_is_available
from app.services.grade_catalog import normalize_grade
from app.services.link_extraction import extract_external_urls
from app.services.role_catalog import apply_dictionary_role, default_rate_for_role_mapping, ensure_specialty_catalog, load_role_dictionary
from app.services.specialist_quality import looks_like_garbage_person_name, specialist_hide_reason
from app.use_cases.source_trace import insert_source
>>>>>>> gitlab-backend/master

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RegistryBinding:
    registry_key: str
    identity_key: str | None
    specialist_id: str | None
<<<<<<< HEAD


def ensure_own_specialists_registry_table(engine) -> None:
=======
    locator: str | None = None


_REGISTRY_TABLE_READY = False


def ensure_own_specialists_registry_table(engine) -> None:
    global _REGISTRY_TABLE_READY
    if _REGISTRY_TABLE_READY:
        return
>>>>>>> gitlab-backend/master
    ddl = [
        """
        CREATE TABLE IF NOT EXISTS own_specialists_registry (
          id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
          registry_key VARCHAR(128) NOT NULL UNIQUE,
          source_url VARCHAR(1024) NOT NULL,
          locator VARCHAR(255),
          raw_text TEXT,
          parsed_payload JSONB,
          specialist_id UUID REFERENCES specialists(id) ON DELETE SET NULL,
          parse_status VARCHAR(20) NOT NULL DEFAULT 'pending',
          is_active BOOLEAN NOT NULL DEFAULT TRUE,
          last_error TEXT,
          last_synced_at TIMESTAMPTZ,
          created_at TIMESTAMPTZ DEFAULT NOW(),
          updated_at TIMESTAMPTZ DEFAULT NOW()
        )
        """,
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS identity_key VARCHAR(128)",
<<<<<<< HEAD
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS is_internal BOOLEAN DEFAULT FALSE",
=======
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS locator VARCHAR(255)",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS raw_text TEXT",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS parsed_payload JSONB",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS parse_status VARCHAR(20) NOT NULL DEFAULT 'pending'",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS last_error TEXT",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS last_synced_at TIMESTAMPTZ",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS is_internal BOOLEAN DEFAULT FALSE",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS specialty_number INTEGER",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS hired_at TIMESTAMPTZ",
        "CREATE INDEX IF NOT EXISTS idx_own_specialists_registry_specialist_id ON own_specialists_registry (specialist_id)",
        "CREATE INDEX IF NOT EXISTS idx_specialists_updated_at ON specialists (updated_at DESC)",
>>>>>>> gitlab-backend/master
    ]
    with engine.begin() as c:
        for q in ddl:
            c.execute(text(q))
<<<<<<< HEAD
=======
    _REGISTRY_TABLE_READY = True
>>>>>>> gitlab-backend/master


def _safe_json_loads(model_text: str) -> dict[str, Any]:
    try:
        t = (model_text or "").strip()
        if t.startswith("```"):
            t = t.strip("`")
            t = t.replace("json", "", 1).strip()
        start = t.find("{")
        end = t.rfind("}")
        if start != -1 and end != -1 and end > start:
            t = t[start : end + 1]
        parsed = json.loads(t)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


<<<<<<< HEAD
=======
async def _extract_registry_specialist_payload(ollama: Any, pre, raw_text: str) -> tuple[dict[str, Any], str | None]:
    if str(os.getenv("OWN_BENCH_FAST_PARSE", "")).strip().lower() in ("1", "true", "yes", "on"):
        return build_fallback_specialist_item(pre), None

    try:
        raw = await ollama.chat(SPECIALIST_EXTRACTION_PROMPT_V2, pre.text, num_predict=1200)
        data = _safe_json_loads(raw)
        items = (data or {}).get("items", [])
        if items:
            return items[0], None
        return build_fallback_specialist_item(pre), "llm_empty_items"
    except Exception as exc:
        log.warning("Own specialist LLM extraction failed; using deterministic fallback: %s", type(exc).__name__)
        return build_fallback_specialist_item(pre), f"{type(exc).__name__}: {exc}"


async def _embed_registry_specialist_payload(ollama: Any, specialist: dict[str, Any]) -> tuple[list[float], str | None]:
    if str(os.getenv("SKIP_EMBEDDINGS", "")).strip().lower() in ("1", "true", "yes", "on"):
        return [], None

    try:
        embedding = ollama.embed(build_search_text(specialist))
        if inspect.isawaitable(embedding):
            embedding = await embedding
        if isinstance(embedding, list):
            return embedding, None
        return [], f"unexpected_embedding_result: {type(embedding).__name__}"
    except Exception as exc:
        log.warning("Own specialist embedding failed; saving without embedding: %s", type(exc).__name__)
        return [], f"{type(exc).__name__}: {exc}"


>>>>>>> gitlab-backend/master
def _registry_locator(item: Any, idx: int) -> str:
    meta = getattr(item, "metadata", {}) or {}
    table_name = str(meta.get("table_name") or "").strip()
    row_index = getattr(item, "row_index", None)
    if table_name and row_index is not None:
        return f"{table_name}:{row_index}"
    if row_index is not None:
        return f"row:{row_index}"
    return f"idx:{idx}"


def _registry_key(source_url: str, locator: str) -> str:
    payload = f"{source_url}|{locator}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]


def _normalize_identity_part(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def _normalize_identity_stack_tokens(values: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for value in values or []:
        token = _normalize_identity_part(value)
        if not token or token in seen:
            continue
        seen.add(token)
        out.append(token)
    return out


def _normalize_identity_contact(value: Any) -> str:
    token = str(value or "").strip().rstrip(".,;:")
    return _normalize_identity_part(token)


_URL_RE = re.compile(r"https?://[^\s,;]+", re.IGNORECASE)
_EMAIL_RE = re.compile(r"\b[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}\b")
_HANDLE_RE = re.compile(r"(?<!\w)@[a-zA-Z0-9_]{4,}")
<<<<<<< HEAD
=======
_RESUME_ROLE_LABEL_RE = re.compile(
    r"(?im)^(?:основной\s+стек|стек|stack|роль|role|специализация|profile)\s*[:\-]\s*(.+?)\s*$"
)


def _extract_registry_resume_url(metadata: dict[str, Any], raw_text: str, payload: dict[str, Any] | None = None) -> str:
    def iter_values(value: Any, depth: int = 0):
        if depth > 5 or value is None:
            return
        if isinstance(value, dict):
            for nested in value.values():
                yield from iter_values(nested, depth + 1)
            return
        if isinstance(value, list):
            for nested in value:
                yield from iter_values(nested, depth + 1)
            return
        yield value

    views = [
        payload or {},
        metadata or {},
        (metadata or {}).get("structured_fields") or {},
        (metadata or {}).get("row_map") or {},
        (metadata or {}).get("external_metadata") or {},
    ]
    keys = (
        "resume_url",
        "cv_url",
        "resume",
        "cv",
        "portfolio_url",
        "source_urls",
    )
    for view in views:
        if not isinstance(view, dict):
            continue
        for key in keys:
            value = view.get(key)
            values = value if isinstance(value, list) else [value]
            for item in values:
                urls = [url for url in extract_external_urls(str(item or "")) if "t.me/" not in url.lower()]
                if urls:
                    return urls[0]

    for item in iter_values(metadata or {}):
        urls = [url for url in extract_external_urls(str(item or "")) if "t.me/" not in url.lower()]
        if urls:
            return urls[0]

    urls = [url for url in extract_external_urls(raw_text) if "t.me/" not in url.lower()]
    return urls[0] if urls else ""


async def _load_registry_resume_text(
    source_fetcher: MCPSourceFetcherClient,
    resume_url: str,
    cache: dict[str, str],
) -> str:
    normalized_url = str(resume_url or "").strip()
    if not normalized_url:
        return ""
    if normalized_url in cache:
        return cache[normalized_url]
    try:
        result = await asyncio.to_thread(source_fetcher.fetch_url, normalized_url)
    except Exception:
        cache[normalized_url] = ""
        return ""
    if not result.ok:
        cache[normalized_url] = ""
        return ""
    parts = [str(item.text or "").strip() for item in result.items if str(item.text or "").strip()]
    cache[normalized_url] = "\n\n".join(parts[:8]).strip()
    return cache[normalized_url]


def _compose_registry_resume_text(raw_text: str, resume_text: str, resume_url: str) -> str:
    if not resume_text.strip():
        return raw_text
    return (
        f"{raw_text.strip()}\n\n---\n"
        f"External source kind: resume\n"
        f"External source URL: {resume_url}\n\n"
        f"{resume_text.strip()}"
    ).strip()


def _extract_role_hint_from_resume_text(resume_text: str) -> str:
    for match in _RESUME_ROLE_LABEL_RE.finditer(resume_text or ""):
        candidate = re.sub(r"\s+", " ", str(match.group(1) or "").strip(" .;,-"))
        if candidate and len(candidate) <= 160:
            return candidate
    return ""


def _enrich_specialist_with_resume(
    specialist: dict[str, Any],
    *,
    resume_url: str,
    resume_text: str,
) -> dict[str, Any]:
    out = dict(specialist or {})
    if resume_url:
        out.setdefault("resume_url", resume_url)
        out.setdefault("cv_url", resume_url)
        source_urls = [str(value or "").strip() for value in (out.get("source_urls") or []) if str(value or "").strip()]
        if resume_url not in source_urls:
            source_urls.insert(0, resume_url)
        out["source_urls"] = source_urls

    role_hint = _extract_role_hint_from_resume_text(resume_text)
    current_role = str(out.get("role") or "").strip().casefold()
    if role_hint and current_role in {"", "-", "unknown", "none", "null", "роль не определена"}:
        out["role"] = role_hint
    stack = [str(value or "").strip() for value in (out.get("stack") or []) if str(value or "").strip()]
    if role_hint and not any(value.casefold() == role_hint.casefold() for value in stack):
        stack.insert(0, role_hint)
    if stack:
        out["stack"] = stack
    return out


_INVALID_REGISTRY_FIELD_VALUES = {
    "",
    "-",
    "—",
    ".",
    "/",
    "\\",
    "unknown",
    "none",
    "null",
    "n/a",
    "нет информации в посте",
}
_REGISTRY_RATE_RE = re.compile(r"\d[\d\s]{1,10}(?:[.,]\d+)?")

_REGISTRY_NAME_KEYS = (
    "name",
    "full_name",
    "candidate",
    "specialist",
    "source_person_name",
    "РРјСЏ",
    "Р¤РРћ",
    "\u0418\u043c\u044f",
    "\u0424\u0418\u041e",
    "\u0424\u0430\u043c\u0438\u043b\u0438\u044f \u0438\u043c\u044f",
    "\u041a\u0430\u043d\u0434\u0438\u0434\u0430\u0442",
    "\u0421\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0441\u0442",
)
_REGISTRY_ROLE_KEYS = (
    "role",
    "specialization",
    "speciality",
    "position",
    "title",
    "РґРѕР»Р¶РЅРѕСЃС‚СЊ",
    "СЂРѕР»СЊ",
    "СЃРїРµС†РёР°Р»РёР·Р°С†РёСЏ",
    "\u0420\u043e\u043b\u044c",
    "\u0414\u043e\u043b\u0436\u043d\u043e\u0441\u0442\u044c",
    "\u041f\u043e\u0437\u0438\u0446\u0438\u044f",
    "\u0421\u043f\u0435\u0446\u0438\u0430\u043b\u0438\u0437\u0430\u0446\u0438\u044f",
)
_REGISTRY_STACK_KEYS = (
    "stack",
    "tech_stack",
    "skills",
    "РћСЃРЅРѕРІРЅРѕР№ СЃС‚РµРє",
    "РЎС‚РµРє",
    "СЃС‚РµРє",
    "\u0421\u0442\u0435\u043a",
    "\u0421\u0442\u044d\u043a",
    "\u041e\u0441\u043d\u043e\u0432\u043d\u043e\u0439 \u0441\u0442\u0435\u043a",
    "\u041a\u043b\u044e\u0447\u0435\u0432\u044b\u0435 \u043d\u0430\u0432\u044b\u043a\u0438",
    "\u041d\u0430\u0432\u044b\u043a\u0438",
)
_REGISTRY_GRADE_KEYS = (
    "grade",
    "level",
    "seniority",
    "Р“СЂРµР№Рґ",
    "РЈСЂРѕРІРµРЅСЊ",
    "\u0413\u0440\u0435\u0439\u0434",
    "\u0423\u0440\u043e\u0432\u0435\u043d\u044c",
)
_REGISTRY_LOCATION_KEYS = (
    "location",
    "city",
    "region",
    "country",
    "Р›РѕРєР°С†РёСЏ",
    "Р“РѕСЂРѕРґ",
    "\u041b\u043e\u043a\u0430\u0446\u0438\u044f",
    "\u0413\u043e\u0440\u043e\u0434",
    "\u0420\u0435\u0433\u0438\u043e\u043d",
    "\u0421\u0442\u0440\u0430\u043d\u0430",
)
_REGISTRY_RATE_KEYS = (
    "rate",
    "salary",
    "cost",
    "price",
    "РЎС‚Р°РІРєР°",
    "Р РµР№С‚",
    "\u0421\u0442\u0430\u0432\u043a\u0430",
    "\u0420\u0435\u0439\u0442",
    "\u041e\u043f\u043b\u0430\u0442\u0430",
)
_REGISTRY_RESUME_KEYS = (
    "resume_url",
    "cv_url",
    "resume",
    "cv",
    "portfolio_url",
    "source_urls",
    "\u0420\u0435\u0437\u044e\u043c\u0435",
    "\u0421\u0441\u044b\u043b\u043a\u0430 \u043d\u0430 \u0440\u0435\u0437\u044e\u043c\u0435",
    "\u0421\u0441\u044b\u043b\u043a\u0430 \u043d\u0430 CV",
    "\u0421\u0441\u044b\u043b\u043a\u0430 CV",
)


def _registry_header_matches(raw_key: Any, normalized_keys: set[str]) -> bool:
    normalized = _normalize_header_name(str(raw_key or ""))
    if not normalized:
        return False
    compact = normalized.replace(" ", "")
    for key in normalized_keys:
        if not key:
            continue
        key_compact = key.replace(" ", "")
        if normalized == key or compact == key_compact:
            return True
        if len(key) >= 3 and (key in normalized or key_compact in compact):
            return True
    return False


def _registry_metadata_views(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    views: list[dict[str, Any]] = []
    queue: list[dict[str, Any]] = []
    if isinstance(metadata, dict):
        queue.append(metadata)
    while queue:
        view = queue.pop(0)
        if not isinstance(view, dict) or view in views:
            continue
        views.append(view)
        for key in ("structured_fields", "row_map", "external_metadata", "metadata"):
            nested = view.get(key)
            if isinstance(nested, dict):
                queue.append(nested)
    return views


def _clean_registry_field(value: Any) -> str:
    if isinstance(value, list):
        for item in value:
            cleaned = _clean_registry_field(item)
            if cleaned:
                return cleaned
        return ""
    text_value = re.sub(r"\s+", " ", str(value or "").replace("\xa0", " ").strip())
    if not text_value:
        return ""
    if text_value.casefold() in _INVALID_REGISTRY_FIELD_VALUES:
        return ""
    return text_value


def _registry_list_values(value: Any) -> list[str]:
    if isinstance(value, list):
        source = value
    elif isinstance(value, tuple):
        source = list(value)
    else:
        source = re.split(r"[,;/|]+|\s{2,}", str(value or ""))
    out: list[str] = []
    seen: set[str] = set()
    for item in source:
        cleaned = _clean_registry_field(item)
        key = cleaned.casefold()
        if not cleaned or key in seen:
            continue
        seen.add(key)
        out.append(cleaned)
    return out


def _first_registry_metadata_value(metadata: dict[str, Any], keys: tuple[str, ...]) -> str:
    normalized_keys = {_normalize_header_name(key) for key in keys}
    for view in _registry_metadata_views(metadata):
        for key in keys:
            if key not in view:
                continue
            cleaned = _clean_registry_field(view.get(key))
            if cleaned:
                return cleaned
    for view in _registry_metadata_views(metadata):
        for key, value in view.items():
            if not _registry_header_matches(key, normalized_keys):
                continue
            cleaned = _clean_registry_field(value)
            if cleaned:
                return cleaned
    return ""


def _parse_registry_rate_hint(value: Any) -> tuple[int | None, int | None]:
    text_value = str(value or "").replace("\xa0", " ")
    values: list[int] = []
    for match in _REGISTRY_RATE_RE.findall(text_value):
        raw = match.replace(" ", "").replace(",", ".")
        try:
            amount = int(float(raw))
        except ValueError:
            continue
        if 100 <= amount <= 100_000:
            values.append(amount)
    if not values:
        return None, None
    if len(values) == 1:
        return values[0], values[0]
    return min(values[:2]), max(values[:2])


def _role_hint_from_registry_metadata(metadata: dict[str, Any]) -> str:
    role_hint = _first_registry_metadata_value(
        metadata,
        (
            "role",
            "specialization",
            "speciality",
            "position",
            "title",
            "должность",
            "роль",
            "специализация",
            "Column 3",
            "column 3",
        ),
    )
    if not role_hint:
        role_hint = _first_registry_metadata_value(
            metadata,
            (
                "stack",
                "tech_stack",
                "skills",
                "Основной стек",
                "Стек",
                "стек",
                "Column 2",
                "column 2",
            ),
        )
    if not role_hint:
        return ""
    if normalize_grade(role_hint):
        return ""
    if _parse_registry_rate_hint(role_hint) != (None, None):
        return ""
    if extract_external_urls(role_hint):
        return ""
    return role_hint


def _ground_registry_payload_in_row(
    specialist: dict[str, Any],
    *,
    metadata: dict[str, Any],
    raw_text: str,
    resume_url: str,
) -> dict[str, Any]:
    out = dict(specialist or {})

    name_hint = _name_hint_from_registry_row(metadata, raw_text)
    if name_hint:
        out["name"] = name_hint

    role_hint = _role_hint_from_registry_metadata(metadata)
    if role_hint:
        out["role"] = role_hint
        stack_values = _registry_list_values(out.get("stack"))
        if not any(value.casefold() == role_hint.casefold() for value in stack_values):
            stack_values.insert(0, role_hint)
        out["stack"] = stack_values

    grade_hint = _first_registry_metadata_value(
        metadata,
        ("grade", "level", "seniority", "Грейд", "Уровень", "Column 2", "column 2"),
    )
    normalized_grade = normalize_grade(grade_hint)
    if normalized_grade:
        out["grade"] = normalized_grade

    location_hint = _location_hint_from_registry_metadata(metadata)
    if location_hint:
        out["location"] = location_hint

    rate_hint = _first_registry_metadata_value(
        metadata,
        ("rate", "salary", "cost", "Ставка", "Рейт", "Column 4", "column 4"),
    )
    rate_min, rate_max = _parse_registry_rate_hint(rate_hint)
    if rate_min is not None or rate_max is not None:
        out["rate_min"] = rate_min
        out["rate_max"] = rate_max
        out.setdefault("currency", "RUB")

    grounded_resume_url = _extract_registry_resume_url(metadata, raw_text, out) or resume_url
    if grounded_resume_url:
        out["resume_url"] = grounded_resume_url
        out["cv_url"] = grounded_resume_url
        source_urls = [str(value or "").strip() for value in (out.get("source_urls") or []) if str(value or "").strip()]
        if grounded_resume_url not in source_urls:
            source_urls.insert(0, grounded_resume_url)
        out["source_urls"] = source_urls

    return out


def _iter_registry_metadata_values(metadata: dict[str, Any], keys: tuple[str, ...]):
    normalized_keys = {_normalize_header_name(key) for key in keys}
    for view in _registry_metadata_views(metadata):
        if not isinstance(view, dict):
            continue
        for key in keys:
            if key in view:
                yield view.get(key)
        for key, value in view.items():
            if _registry_header_matches(key, normalized_keys):
                yield value


def _first_registry_metadata_value(metadata: dict[str, Any], keys: tuple[str, ...]) -> str:
    for value in _iter_registry_metadata_values(metadata, keys):
        cleaned = _clean_registry_field(value)
        if cleaned:
            return cleaned
    return ""


def _extract_registry_resume_url(metadata: dict[str, Any], raw_text: str, payload: dict[str, Any] | None = None) -> str:
    def _urls_from_value(value: Any) -> list[str]:
        values = value if isinstance(value, list) else [value]
        out: list[str] = []
        for item in values:
            out.extend(url for url in extract_external_urls(str(item or "")) if "t.me/" not in url.lower())
        return out

    for view in (payload or {}, metadata or {}):
        if not isinstance(view, dict):
            continue
        for value in _iter_registry_metadata_values(view, _REGISTRY_RESUME_KEYS):
            urls = _urls_from_value(value)
            if urls:
                return urls[0]

    for view in _registry_metadata_views(metadata or {}):
        if not isinstance(view, dict):
            continue
        for value in _iter_registry_metadata_values(view, _REGISTRY_RESUME_KEYS):
            urls = _urls_from_value(value)
            if urls:
                return urls[0]

    urls = [url for url in extract_external_urls(raw_text) if "t.me/" not in url.lower()]
    return urls[0] if urls else ""


def _looks_like_registry_location(value: Any) -> bool:
    candidate = _clean_registry_field(value)
    if not candidate:
        return False
    if not re.search(r"[A-Za-zА-Яа-яЁё]", candidate):
        return False
    if normalize_grade(candidate):
        return False
    if _parse_registry_rate_hint(candidate) != (None, None):
        return False
    if extract_external_urls(candidate):
        return False
    return True


def _location_hint_from_registry_metadata(metadata: dict[str, Any], *positional_keys: str) -> str:
    """Positional columns are unreliable: «Column 4» of the own-bench sheet holds the rate,
    so a location is only accepted when it looks like a place and not like a number."""
    named = _first_registry_metadata_value(metadata, _REGISTRY_LOCATION_KEYS)
    if _looks_like_registry_location(named):
        return named
    for value in _iter_registry_metadata_values(metadata, tuple(positional_keys)):
        cleaned = _clean_registry_field(value)
        if _looks_like_registry_location(cleaned):
            return cleaned
    return ""


def _role_hint_from_registry_metadata(metadata: dict[str, Any]) -> str:
    role_hint = _first_registry_metadata_value(metadata, (*_REGISTRY_ROLE_KEYS, "Column 3", "column 3"))
    if not role_hint:
        role_hint = _first_registry_metadata_value(metadata, (*_REGISTRY_STACK_KEYS, "Column 2", "column 2"))
    if not role_hint:
        return ""
    if normalize_grade(role_hint):
        return ""
    if _parse_registry_rate_hint(role_hint) != (None, None):
        return ""
    if extract_external_urls(role_hint):
        return ""
    return role_hint


def _extract_registry_specialist_name(raw_text: str) -> str:
    normalized_name_headers = {_normalize_header_name(key) for key in _REGISTRY_NAME_KEYS}
    for line in (raw_text or "").splitlines():
        if ":" not in line:
            continue
        header, value = line.split(":", 1)
        if not _registry_header_matches(header, normalized_name_headers):
            continue
        candidate = _clean_registry_field(value)
        if candidate:
            return candidate
    return "-"


def _ground_registry_payload_in_row(
    specialist: dict[str, Any],
    *,
    metadata: dict[str, Any],
    raw_text: str,
    resume_url: str,
) -> dict[str, Any]:
    out = dict(specialist or {})

    name_hint = _name_hint_from_registry_row(metadata, raw_text)
    if name_hint:
        out["name"] = name_hint

    role_hint = _role_hint_from_registry_metadata(metadata)
    if role_hint:
        out["role"] = role_hint
        stack_values = _registry_list_values(out.get("stack"))
        if not any(value.casefold() == role_hint.casefold() for value in stack_values):
            stack_values.insert(0, role_hint)
        out["stack"] = stack_values

    grade_hint = _first_registry_metadata_value(metadata, (*_REGISTRY_GRADE_KEYS, "Column 3", "column 3"))
    normalized_grade = normalize_grade(grade_hint)
    if normalized_grade:
        out["grade"] = normalized_grade

    location_hint = _location_hint_from_registry_metadata(metadata, "Column 4", "column 4")
    if location_hint:
        out["location"] = location_hint

    rate_hint = _first_registry_metadata_value(metadata, (*_REGISTRY_RATE_KEYS, "Column 5", "column 5"))
    rate_min, rate_max = _parse_registry_rate_hint(rate_hint)
    if rate_min is not None or rate_max is not None:
        out["rate_min"] = rate_min
        out["rate_max"] = rate_max
        out.setdefault("currency", "RUB")

    grounded_resume_url = _extract_registry_resume_url(metadata, raw_text, out) or resume_url
    if grounded_resume_url:
        out["resume_url"] = grounded_resume_url
        out["cv_url"] = grounded_resume_url
        source_urls = [str(value or "").strip() for value in (out.get("source_urls") or []) if str(value or "").strip()]
        if grounded_resume_url not in source_urls:
            source_urls.insert(0, grounded_resume_url)
        out["source_urls"] = source_urls

    row_summary_parts = [
        f"Имя: {name_hint}" if name_hint else "",
        f"Стек: {role_hint}" if role_hint else "",
        f"Грейд: {normalized_grade}" if normalized_grade else "",
        f"Локация: {location_hint}" if location_hint else "",
        f"Ставка: {rate_min or rate_max}" if (rate_min or rate_max) else "",
        f"CV: {grounded_resume_url}" if grounded_resume_url else "",
    ]
    row_summary = "; ".join(part for part in row_summary_parts if part)
    if row_summary:
        out["table_row_summary"] = row_summary
        description = str(out.get("description") or "").strip()
        if row_summary not in description:
            out["description"] = f"{description}\n\nТабличная строка: {row_summary}".strip()

    return out
>>>>>>> gitlab-backend/master


def _extract_registry_contact_tokens(raw_text: str, payload: dict[str, Any]) -> list[str]:
    tokens: list[str] = []
    seen: set[str] = set()

    def _push(value: Any) -> None:
        normalized = _normalize_identity_contact(value)
        if not normalized or normalized in seen:
            return
        seen.add(normalized)
        tokens.append(normalized)

    payload_keys = (
        "resume_url",
        "cv_url",
        "portfolio_url",
        "telegram",
        "telegram_url",
        "email",
        "phone",
        "contact",
        "contacts",
        "linkedin_url",
        "github_url",
    )
    for key in payload_keys:
        value = (payload or {}).get(key)
        if isinstance(value, list):
            for item in value:
                _push(item)
        else:
            _push(value)

    text_in = raw_text or ""
    for match in _URL_RE.findall(text_in):
        _push(match)
    for match in _EMAIL_RE.findall(text_in):
        _push(match)
    for match in _HANDLE_RE.findall(text_in):
        _push(match)
    return tokens


def _normalize_source_index(locator: str) -> str:
    text_value = (locator or "").strip()
    for sep in (":", "#"):
        if sep in text_value:
            tail = text_value.rsplit(sep, 1)[-1].strip()
            if tail:
                return tail
    return text_value or "-"


def _normalize_header_name(value: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", " ", (value or "").strip().lower()).strip()


<<<<<<< HEAD
=======
def _normalize_header_name(value: str) -> str:
    return re.sub(r"[^a-z\u0430-\u044f\u04510-9]+", " ", (value or "").strip().lower()).strip()


>>>>>>> gitlab-backend/master
def _extract_registry_specialist_name(raw_text: str) -> str:
    name_headers = (
        "имя",
        "фио",
        "ф и о",
        "фамилия имя",
        "специалист",
        "кандидат",
        "name",
        "full name",
        "candidate",
        "specialist",
        "resource name",
        "consultant",
<<<<<<< HEAD
        "column 1",
=======
>>>>>>> gitlab-backend/master
    )
    for line in (raw_text or "").splitlines():
        if ":" not in line:
            continue
        header, value = line.split(":", 1)
        normalized_header = _normalize_header_name(header)
        if not normalized_header:
            continue
        if any(token in normalized_header for token in name_headers):
            candidate = value.strip()
<<<<<<< HEAD
            if candidate:
=======
            if _is_usable_registry_person_name(candidate):
>>>>>>> gitlab-backend/master
                return candidate
    return "-"


<<<<<<< HEAD
_INVALID_NAME_VALUES = {"-", "—", "null", "none", "unknown", "n/a"}
=======
_INVALID_NAME_VALUES = {
    "-",
    "—",
    "null",
    "none",
    "unknown",
    "n/a",
    "бенч",
    "наш бенч",
    "bench",
    "own bench",
    "own",
}
>>>>>>> gitlab-backend/master
_ROLE_LIKE_NAME_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|designer|manager|architect|analyst|consultant|specialist|candidate|"
    r"разработчик|дизайнер|менеджер|архитектор|аналитик|специалист|кандидат|"
<<<<<<< HEAD
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead"
=======
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead|sap|abap|1c|1с"
>>>>>>> gitlab-backend/master
    r")\b"
)


<<<<<<< HEAD
def _extract_registry_specialist_name_from_payload(payload: dict[str, Any], *, role: str | None = None) -> str:
    candidate = str((payload or {}).get("name") or "").strip()
    if not candidate:
        return "-"
    if candidate.lower() in _INVALID_NAME_VALUES:
        return "-"
    if role and candidate.casefold() == str(role).strip().casefold():
        return "-"
    if any(ch.isdigit() for ch in candidate):
        return "-"
    if _ROLE_LIKE_NAME_RE.search(candidate):
=======
def _is_usable_registry_person_name(value: Any) -> bool:
    candidate = _clean_registry_field(value)
    if not candidate:
        return False
    folded = candidate.casefold().replace("ё", "е")
    if folded in _INVALID_NAME_VALUES:
        return False
    if looks_like_garbage_person_name(candidate):
        return False
    if any(ch.isdigit() for ch in candidate):
        return False
    if _ROLE_LIKE_NAME_RE.search(candidate):
        return False
    return True


def _name_hint_from_registry_row(metadata: dict[str, Any], raw_text: str) -> str:
    """Column 1 of the own-bench sheet is the bucket («бенч»), not ФИО.

    Real names live in the labeled «Имя» field / raw_text line.
    """
    from_text = _extract_registry_specialist_name(raw_text)
    if _is_usable_registry_person_name(from_text) and from_text != "-":
        return from_text
    named = _first_registry_metadata_value(metadata, _REGISTRY_NAME_KEYS)
    if _is_usable_registry_person_name(named):
        return named
    return ""


def _specialist_name_tokens(value: Any) -> list[str]:
    return [token.casefold() for token in re.findall(r"[A-Za-zА-Яа-яЁё]+", str(value or "")) if len(token) >= 2]


def _is_registry_name_grounded(candidate: str, raw_text: str) -> bool:
    tokens = _specialist_name_tokens(candidate)
    if not tokens:
        return False
    haystack = str(raw_text or "").casefold()
    if not haystack:
        return False
    return all(token in haystack for token in tokens)


def _extract_registry_specialist_name_from_payload(payload: dict[str, Any], *, role: str | None = None, raw_text: str | None = None) -> str:
    candidate = str((payload or {}).get("name") or "").strip()
    if not _is_usable_registry_person_name(candidate):
        return "-"
    if role and candidate.casefold() == str(role).strip().casefold():
        return "-"
    if raw_text is not None and not _is_registry_name_grounded(candidate, raw_text):
>>>>>>> gitlab-backend/master
        return "-"
    return candidate


<<<<<<< HEAD
=======
def _has_registry_name_or_contact(raw_text: str, payload: dict[str, Any]) -> bool:
    return _resolve_registry_specialist_name(raw_text, payload) != "-" or bool(_extract_registry_contact_tokens(raw_text, payload))


def _has_registry_profile(payload: dict[str, Any]) -> bool:
    role = str((payload or {}).get("role") or "").strip()
    role_norm = role.casefold()
    stack = [str(item or "").strip() for item in ((payload or {}).get("stack") or []) if str(item or "").strip()]
    invalid_roles = {"", "-", "—", "unknown", "none", "null", "специалист", "кандидат"}
    return role_norm not in invalid_roles or bool(stack)


def _is_registry_specialist_candidate(raw_text: str, payload: dict[str, Any]) -> bool:
    text_value = str(raw_text or "").strip()
    if not text_value:
        return False
    lowered = _normalize_identity_part(text_value)
    noise_markers = (
        "итого",
        "total",
        "комментарий",
        "примечание",
        "легенда",
        "пример заполнения",
    )
    if any(marker in lowered for marker in noise_markers) and not _has_registry_name_or_contact(text_value, payload):
        return False
    return _has_registry_name_or_contact(text_value, payload) and _has_registry_profile(payload)


_HIDDEN_REGISTRY_ROW_RE = re.compile(
    r"(?i)\b(hidden|hide|archived?|archive|inactive|disabled|deleted|remove|skip|do\s*not\s*use)\b|"
    r"(?:скрыт|скрыто|скрытый|архив|архивн|не\s*брать|не\s*использовать|убрать|удален|удалён|неактив)"
)
_HIDDEN_REGISTRY_ROW_MARKERS = (
    "hidden",
    "hide",
    "archived",
    "archive",
    "inactive",
    "disabled",
    "deleted",
    "remove",
    "skip",
    "do not use",
    "скрыт",
    "скрыто",
    "скрытый",
    "архив",
    "архивн",
    "не брать",
    "не использовать",
    "убрать",
    "удален",
    "удалён",
    "неактив",
)


_HIDDEN_STATUS_HEADERS = {
    "status",
    "availability",
    "comment",
    "comments",
    "note",
    "notes",
    "состояние",
    "статус",
    "доступность",
    "комментарий",
    "примечание",
    "hidden",
    "скрыт",
}


def _registry_value_is_hidden_marker(value: Any) -> bool:
    normalized = re.sub(r"\s+", " ", str(value or "").strip().casefold())
    if not normalized or len(normalized) > 80:
        return False
    return bool(_HIDDEN_REGISTRY_ROW_RE.search(normalized)) or any(
        marker == normalized or marker in normalized for marker in _HIDDEN_REGISTRY_ROW_MARKERS
    )


def _is_registry_row_hidden(raw_text: str, payload: dict[str, Any] | None = None) -> bool:
    """Hide only when a status-like sheet cell says so — never because a CV mentions «архив»."""
    payload = payload or {}
    values: list[str] = []
    for key in ("status", "availability", "comment", "comments", "note", "notes"):
        value = payload.get(key)
        if isinstance(value, list):
            values.extend(str(item or "") for item in value)
        else:
            values.append(str(value or ""))
    for line in str(raw_text or "").splitlines():
        if ":" not in line:
            continue
        header, value = line.split(":", 1)
        normalized_header = _normalize_header_name(header)
        if normalized_header in _HIDDEN_STATUS_HEADERS:
            values.append(value)
    return any(_registry_value_is_hidden_marker(value) for value in values)


>>>>>>> gitlab-backend/master
def _resolve_registry_specialist_name(raw_text: str, payload: dict[str, Any]) -> str:
    from_text = _extract_registry_specialist_name(raw_text)
    if from_text != "-":
        return from_text
<<<<<<< HEAD
    from_payload = _extract_registry_specialist_name_from_payload(payload, role=payload.get("role"))
=======
    from_payload = _extract_registry_specialist_name_from_payload(payload, role=payload.get("role"), raw_text=raw_text)
>>>>>>> gitlab-backend/master
    if from_payload != "-":
        return from_payload
    return "-"


def _build_registry_identity_key(source_url: str, raw_text: str, payload: dict[str, Any], locator: str) -> str:
    name = _normalize_identity_part(_resolve_registry_specialist_name(raw_text, payload))
    role = _normalize_identity_part((payload or {}).get("role"))
    stack_tokens = _normalize_identity_stack_tokens((payload or {}).get("stack") or [])
    contact_tokens = _extract_registry_contact_tokens(raw_text, payload)

<<<<<<< HEAD
    identity_parts = [f"source={_normalize_identity_part(source_url)}"]
=======
    source_token = "own_bench" if is_known_own_bench_source_url(source_url) else _normalize_identity_part(source_url)
    resume_url = _normalize_identity_part(
        str((payload or {}).get("resume_url") or (payload or {}).get("cv_url") or "")
    )
    identity_parts = [f"source={source_token}"]
    if resume_url:
        identity_parts.append(f"resume={resume_url}")
>>>>>>> gitlab-backend/master
    if contact_tokens:
        identity_parts.append("contacts=" + "|".join(contact_tokens[:4]))
    if name and name != "-":
        identity_parts.append(f"name={name}")
    if role:
        identity_parts.append(f"role={role}")
    if stack_tokens:
        identity_parts.append("stack=" + "|".join(stack_tokens[:4]))

    if len(identity_parts) == 1:
        normalized_raw = _normalize_identity_part(raw_text)[:400]
        if normalized_raw:
            identity_parts.append(f"raw={normalized_raw}")
        else:
            identity_parts.append(f"locator={_normalize_identity_part(locator)}")

    payload_text = "|".join(identity_parts)
    return hashlib.sha256(payload_text.encode("utf-8")).hexdigest()[:32]


def _own_registry_synthetic_id(identity_key: str | None, role: str, stack: list[str], grade: str | None, rate_hint: int | None) -> str:
    if identity_key:
        return hashlib.sha256(f"own_registry|{identity_key}".encode("utf-8")).hexdigest()[:16]
    return generate_synthetic_id(role, stack, grade, rate_hint)


<<<<<<< HEAD
=======
def _resolve_registry_metadata_name(source_meta: dict[str, Any]) -> str:
    views: list[dict[str, Any]] = []
    if isinstance(source_meta, dict):
        views.append(source_meta)
        for key in ("structured_fields", "row_map", "external_metadata"):
            view = source_meta.get(key) or {}
            if isinstance(view, dict):
                views.append(view)
                nested_structured = view.get("structured_fields") or {}
                nested_row_map = view.get("row_map") or {}
                if isinstance(nested_structured, dict):
                    views.append(nested_structured)
                if isinstance(nested_row_map, dict):
                    views.append(nested_row_map)

    keys = (
        "source_person_name",
        "name",
        "full_name",
        "candidate",
        "specialist",
        "contact",
        "\u0418\u043c\u044f",
        "\u0424\u0418\u041e",
    )
    for view in views:
        for key in keys:
            candidate = str(view.get(key) or "").strip()
            if _is_usable_registry_person_name(candidate):
                return candidate
    return "-"


>>>>>>> gitlab-backend/master
def _build_registry_source_meta(source_meta: dict[str, Any], *, source_url: str, locator: str, specialist_name: str) -> dict[str, Any]:
    out = dict(source_meta or {})
    out["manager_name"] = "-"
    out["source_kind"] = "file"
<<<<<<< HEAD
    out["source_index"] = _normalize_source_index(locator)
    out["source_person_name"] = (specialist_name or "-").strip() or "-"
    out["source_display"] = (
        f"Менеджер: -; "
        f"Ссылка на файл: {source_url}; "
        f"Специалист: {out['source_person_name']}"
    )
=======
    out["bench_origin"] = "own"
    out["partner_company"] = "Наш бенч"
    out["partner_name"] = "Наш бенч"
    out["company_name"] = "Наш бенч"
    out["company"] = "Наш бенч"
    out["external_url"] = source_url
    out["source_url"] = source_url
    out["partner_source_url"] = source_url
    out["source_index"] = _normalize_source_index(locator)
    resolved_name = (specialist_name or "-").strip() or "-"
    if resolved_name == "-":
        resolved_name = _resolve_registry_metadata_name(out)
    out["source_person_name"] = resolved_name
    display_parts = [
        "Менеджер: -",
        f"Ссылка на файл: {source_url}",
    ]
    if out["source_index"] != "-":
        display_parts.append(f"Строка: {out['source_index']}")
    if out["source_person_name"] != "-":
        display_parts.append(f"Специалист: {out['source_person_name']}")
    out["source_display"] = "; ".join(display_parts)
>>>>>>> gitlab-backend/master
    return out


def _external_source_ids(source_url: str, locator: str) -> tuple[int, int]:
    chat_hash = int(hashlib.sha256(source_url.encode("utf-8")).hexdigest()[:15], 16)
    msg_hash = int(hashlib.sha256(f"{source_url}|{locator}".encode("utf-8")).hexdigest()[:15], 16)
    return -chat_hash, msg_hash


def _upsert_registry_row(
    engine,
    *,
    registry_key: str,
    identity_key: str | None,
    source_url: str,
    locator: str,
    raw_text: str,
    parsed_payload: dict[str, Any] | None,
    specialist_id: str | None,
    parse_status: str,
    last_error: str | None,
<<<<<<< HEAD
=======
    is_active: bool = True,
>>>>>>> gitlab-backend/master
) -> None:
    q = text(
        """
        INSERT INTO own_specialists_registry(
          registry_key,
          identity_key,
          source_url,
          locator,
          raw_text,
          parsed_payload,
          specialist_id,
          parse_status,
          is_active,
          last_error,
          last_synced_at,
          updated_at
        )
        VALUES (
          :registry_key,
          :identity_key,
          :source_url,
          :locator,
          :raw_text,
          CAST(:parsed_payload AS jsonb),
          :specialist_id,
          :parse_status,
<<<<<<< HEAD
          TRUE,
=======
          :is_active,
>>>>>>> gitlab-backend/master
          :last_error,
          NOW(),
          NOW()
        )
        ON CONFLICT(registry_key) DO UPDATE SET
          identity_key = EXCLUDED.identity_key,
          raw_text = EXCLUDED.raw_text,
          parsed_payload = EXCLUDED.parsed_payload,
          specialist_id = COALESCE(EXCLUDED.specialist_id, own_specialists_registry.specialist_id),
          parse_status = EXCLUDED.parse_status,
<<<<<<< HEAD
          is_active = TRUE,
=======
          is_active = EXCLUDED.is_active,
>>>>>>> gitlab-backend/master
          last_error = EXCLUDED.last_error,
          last_synced_at = NOW(),
          updated_at = NOW()
        """
    )
    with engine.begin() as c:
        c.execute(
            q,
            {
                "registry_key": registry_key,
                "identity_key": identity_key,
                "source_url": source_url,
                "locator": locator,
                "raw_text": raw_text,
                "parsed_payload": json.dumps(parsed_payload or {}, ensure_ascii=False),
                "specialist_id": specialist_id,
                "parse_status": parse_status,
                "last_error": last_error,
<<<<<<< HEAD
=======
                "is_active": is_active,
>>>>>>> gitlab-backend/master
            },
        )


<<<<<<< HEAD
def _load_registry_bindings(engine, source_url: str) -> tuple[dict[str, RegistryBinding], dict[str, RegistryBinding]]:
    q = text(
        """
        SELECT registry_key, identity_key, specialist_id
        FROM own_specialists_registry
        WHERE source_url = :source_url AND is_active = TRUE
        """
    )
    with engine.begin() as c:
        rows = c.execute(q, {"source_url": source_url}).mappings().all()
    by_registry_key: dict[str, RegistryBinding] = {}
    by_identity_key: dict[str, RegistryBinding] = {}
=======
def _mark_registry_row_sync_error(
    engine,
    registry_key: str,
    error: str,
) -> None:
    with engine.begin() as c:
        row = c.execute(
            text(
                """
                UPDATE own_specialists_registry
                SET parse_status = CASE WHEN specialist_id IS NOT NULL THEN 'ok' ELSE parse_status END,
                    is_active = CASE WHEN specialist_id IS NOT NULL THEN TRUE ELSE is_active END,
                    last_error = :error,
                    last_synced_at = NOW(),
                    updated_at = NOW()
                WHERE registry_key = :registry_key
                RETURNING specialist_id
                """
            ),
            {"registry_key": registry_key, "error": error[:1000]},
        ).mappings().first()
        specialist_id = str(row["specialist_id"]) if row and row.get("specialist_id") else ""
        if specialist_id:
            c.execute(
                text(
                    """
                    UPDATE specialists
                    SET is_internal = TRUE,
                        expires_at = NULL,
                        updated_at = NOW()
                    WHERE id = :specialist_id
                    """
                ),
                {"specialist_id": specialist_id},
            )


def _registry_source_url_filter(source_url: str, *, param_prefix: str = "su") -> tuple[str, dict[str, str]]:
    urls: list[str] = []
    seen: set[str] = set()
    for candidate in own_bench_source_url_variants(source_url):
        value = str(candidate or "").strip()
        if not value or value in seen:
            continue
        seen.add(value)
        urls.append(value)
    if not urls:
        return "FALSE", {}
    params = {f"{param_prefix}_{index}": value for index, value in enumerate(urls)}
    clause = "source_url IN (" + ", ".join(f":{name}" for name in params) + ")"
    return clause, params


def _load_registry_sync_baseline(engine, source_url: str) -> dict[str, int]:
    """Baseline for partial-fetch guard — count people, not duplicate registry rows."""
    source_filter, params = _registry_source_url_filter(source_url)
    q = text(
        f"""
        SELECT
          COUNT(DISTINCT specialist_id) FILTER (
            WHERE is_active = TRUE
              AND COALESCE(parse_status, '') = 'ok'
              AND specialist_id IS NOT NULL
          ) AS active_ok_rows,
          COUNT(DISTINCT specialist_id) FILTER (
            WHERE COALESCE(parse_status, '') = 'ok'
              AND specialist_id IS NOT NULL
              AND COALESCE(last_error, '') <> 'hidden_registry_row'
          ) AS known_ok_rows,
          COUNT(DISTINCT specialist_id) FILTER (
            WHERE specialist_id IS NOT NULL
              AND COALESCE(last_error, '') <> 'hidden_registry_row'
          ) AS historical_bound_rows
        FROM own_specialists_registry
        WHERE {source_filter}
        """
    )
    with engine.begin() as c:
        row = c.execute(q, params).mappings().first() or {}
    return {
        "active_ok_rows": int(row.get("active_ok_rows") or 0),
        "known_ok_rows": int(row.get("known_ok_rows") or 0),
        "historical_bound_rows": int(row.get("historical_bound_rows") or 0),
    }


def _own_bench_min_fetch_ratio() -> float:
    try:
        ratio = float(os.getenv("OWN_BENCH_SYNC_MIN_FETCH_RATIO", "0.6"))
    except Exception:
        ratio = 0.6
    return max(0.1, min(1.0, ratio))


def _is_suspicious_partial_registry_fetch(fetched_rows: int, baseline_rows: int) -> bool:
    if baseline_rows < 5:
        return False
    if fetched_rows >= baseline_rows:
        return False
    min_expected = max(3, int(baseline_rows * _own_bench_min_fetch_ratio()))
    return fetched_rows < min_expected


def _restore_registry_rows_after_partial_fetch(engine, source_url: str) -> int:
    source_filter, params = _registry_source_url_filter(source_url)
    q = text(
        f"""
        WITH restored_registry AS (
          UPDATE own_specialists_registry
          SET is_active = TRUE,
              parse_status = 'ok',
              last_error = NULL,
              updated_at = NOW()
          WHERE {source_filter}
            AND specialist_id IS NOT NULL
            AND COALESCE(last_error, '') <> 'hidden_registry_row'
          RETURNING specialist_id
        )
        UPDATE specialists s
        SET is_internal = TRUE,
            expires_at = NULL,
            updated_at = NOW()
        WHERE s.id IN (SELECT specialist_id FROM restored_registry)
        RETURNING s.id
        """
    )
    with engine.begin() as c:
        rows = c.execute(q, params).mappings().all()
    return len(rows)


def _resolve_registry_binding(
    *,
    registry_key: str,
    identity_key: str | None,
    locator: str,
    source_url: str,
    raw_text: str = "",
    payload: dict[str, Any] | None = None,
    existing_by_registry_key: dict[str, RegistryBinding],
    existing_by_identity_key: dict[str, RegistryBinding],
    existing_by_locator: dict[str, RegistryBinding],
) -> RegistryBinding | None:
    binding = existing_by_registry_key.get(registry_key)
    if binding:
        return binding
    if identity_key:
        binding = existing_by_identity_key.get(identity_key)
        if binding:
            return binding
    for variant in own_bench_source_url_variants(source_url):
        binding = existing_by_registry_key.get(_registry_key(variant, locator))
        if binding:
            return binding
        if payload is not None:
            variant_identity = _build_registry_identity_key(variant, raw_text, payload, locator)
            binding = existing_by_identity_key.get(variant_identity)
            if binding:
                return binding
    return existing_by_locator.get(locator)


def _load_registry_bindings(
    engine, source_url: str
) -> tuple[dict[str, RegistryBinding], dict[str, RegistryBinding], dict[str, RegistryBinding]]:
    source_filter, params = _registry_source_url_filter(source_url)
    q = text(
        f"""
        SELECT registry_key, identity_key, specialist_id, locator
        FROM own_specialists_registry
        WHERE {source_filter} AND is_active = TRUE
        """
    )
    with engine.begin() as c:
        rows = c.execute(q, params).mappings().all()
    by_registry_key: dict[str, RegistryBinding] = {}
    by_identity_key: dict[str, RegistryBinding] = {}
    by_locator: dict[str, RegistryBinding] = {}
>>>>>>> gitlab-backend/master
    for row in rows:
        binding = RegistryBinding(
            registry_key=str(row["registry_key"]),
            identity_key=(str(row["identity_key"]) if row.get("identity_key") else None),
            specialist_id=(str(row["specialist_id"]) if row.get("specialist_id") else None),
<<<<<<< HEAD
=======
            locator=(str(row["locator"]) if row.get("locator") else None),
>>>>>>> gitlab-backend/master
        )
        by_registry_key[binding.registry_key] = binding
        if binding.identity_key and binding.identity_key not in by_identity_key:
            by_identity_key[binding.identity_key] = binding
<<<<<<< HEAD
    return by_registry_key, by_identity_key
=======
        if binding.locator and binding.locator not in by_locator:
            by_locator[binding.locator] = binding
    return by_registry_key, by_identity_key, by_locator
>>>>>>> gitlab-backend/master


def _deactivate_registry_row(engine, registry_key: str, specialist_id: str | None) -> None:
    with engine.begin() as c:
        c.execute(
            text(
                """
                UPDATE own_specialists_registry
<<<<<<< HEAD
                SET is_active = FALSE, updated_at = NOW()
=======
                SET is_active = FALSE,
                    last_error = CASE
                      WHEN COALESCE(last_error, '') = '' THEN 'hidden_registry_row'
                      ELSE last_error
                    END,
                    updated_at = NOW()
>>>>>>> gitlab-backend/master
                WHERE registry_key = :registry_key
                """
            ),
            {"registry_key": registry_key},
        )
    _deactivate_unbound_internal_specialist(engine, specialist_id)


def _deactivate_unbound_internal_specialist(engine, specialist_id: str | None) -> None:
    if not specialist_id:
        return
    with engine.begin() as c:
        active_bindings = c.execute(
            text(
                """
                SELECT COUNT(*)
                FROM own_specialists_registry
                WHERE specialist_id = :specialist_id
                  AND is_active = TRUE
                """
            ),
            {"specialist_id": specialist_id},
        ).scalar_one()
        if int(active_bindings or 0) == 0:
            c.execute(
                text(
                    """
                    UPDATE specialists
                    SET is_internal = FALSE,
                        status = CASE WHEN status = 'active' THEN 'hidden' ELSE status END,
                        updated_at = NOW()
                    WHERE id = :specialist_id
                    """
                ),
                {"specialist_id": specialist_id},
            )


def deactivate_registry_source(engine, source_url: str) -> int:
    q = text(
        """
        SELECT registry_key, specialist_id
        FROM own_specialists_registry
        WHERE source_url = :source_url AND is_active = TRUE
        """
    )
    with engine.begin() as c:
        rows = c.execute(q, {"source_url": source_url}).mappings().all()
    for row in rows:
        _deactivate_registry_row(
            engine,
            str(row["registry_key"]),
            str(row["specialist_id"]) if row.get("specialist_id") else None,
        )
    return len(rows)


def _upsert_internal_specialist(
    engine,
    data: dict[str, Any],
    original_text: str,
    embedding: list[float] | None,
    status: str,
    *,
    identity_key: str | None = None,
) -> str:
<<<<<<< HEAD
    role = data.get("role") or "Unknown"
    stack = data.get("stack") or []
    grade = data.get("grade")
=======
    data = dict(data or {})
    original_role = str(data.get("role") or "").strip()
    stack = data.get("stack") or []
    role_entries = load_role_dictionary(engine)
    ensure_specialty_catalog(engine, role_entries)
    role_mapping = apply_dictionary_role(
        role_entries,
        role=original_role,
        description=" ".join(str(part or "") for part in [data.get("description"), original_text] if part),
        stack=stack,
    )
    if role_mapping.get("role_mapped"):
        role = str(role_mapping["role"]).strip()
        data["role"] = role
        if not stack:
            stack = [role]
            data["stack"] = stack
    else:
        role = original_role
        data["role"] = role
    raw_grade = data.get("grade")
    grade = normalize_grade(raw_grade) or (str(raw_grade).strip()[:50] if raw_grade else None)
    data["grade"] = grade
    data["specialty_number"] = role_mapping.get("specialty_number")
    if not data.get("rate_min") and not data.get("rate_max"):
        default_rate = default_rate_for_role_mapping(role_entries, role_mapping, grade)
        if default_rate:
            data["rate_max"] = default_rate
>>>>>>> gitlab-backend/master
    exp = data.get("experience_years_min")
    if data.get("experience_years_min") == data.get("experience_years_max"):
        exp = data.get("experience_years_min")
    rate_hint = data.get("rate_min") or data.get("rate_max")
    syn = _own_registry_synthetic_id(identity_key, role, stack, grade, rate_hint)
    emb = None
    if embedding and len(embedding) == VECTOR_DIM:
        emb = "[" + ",".join(f"{x:.8f}" for x in embedding) + "]"
    hired_at = datetime.now(timezone.utc) if status == "hired" else None

    q = text(
        """
        INSERT INTO specialists(
<<<<<<< HEAD
          synthetic_id, role, stack, grade, experience_years,
          rate_min, rate_max, currency, location,
          description, original_text, embedding, status, expires_at, hired_at, is_internal
        )
        VALUES (
          :syn, :role, CAST(:stack AS jsonb), :grade, :exp,
=======
          synthetic_id, role, specialty_number, stack, grade, experience_years,
          rate_min, rate_max, currency, location,
          description, original_text, embedding, status, expires_at, hired_at, is_internal, public_id
        )
        VALUES (
          :syn, :role, :specialty_number, CAST(:stack AS jsonb), :grade, :exp,
>>>>>>> gitlab-backend/master
          :rmin, :rmax, :cur, :loc,
          :desc, :orig,
          CAST(:emb AS vector),
          :status,
<<<<<<< HEAD
          NOW() + interval '30 days',
          :hired_at,
          TRUE
        )
        ON CONFLICT(synthetic_id) DO UPDATE SET
          role = EXCLUDED.role,
=======
          NULL,
          :hired_at,
          TRUE,
          nextval('specialists_public_id_seq')
        )
        ON CONFLICT(synthetic_id) DO UPDATE SET
          role = EXCLUDED.role,
          specialty_number = EXCLUDED.specialty_number,
>>>>>>> gitlab-backend/master
          stack = EXCLUDED.stack,
          grade = EXCLUDED.grade,
          experience_years = EXCLUDED.experience_years,
          rate_min = EXCLUDED.rate_min,
          rate_max = EXCLUDED.rate_max,
          currency = EXCLUDED.currency,
          location = EXCLUDED.location,
          description = EXCLUDED.description,
          original_text = EXCLUDED.original_text,
          embedding = COALESCE(EXCLUDED.embedding, specialists.embedding),
          status = EXCLUDED.status,
<<<<<<< HEAD
          expires_at = NOW() + interval '30 days',
          hired_at = EXCLUDED.hired_at,
          is_internal = TRUE,
=======
          expires_at = NULL,
          hired_at = EXCLUDED.hired_at,
          is_internal = TRUE,
          public_id = COALESCE(specialists.public_id, EXCLUDED.public_id),
>>>>>>> gitlab-backend/master
          updated_at = NOW()
        RETURNING id
        """
    )
    with engine.begin() as c:
        sid = c.execute(
            q,
            {
                "syn": syn,
                "role": role,
<<<<<<< HEAD
=======
                "specialty_number": data.get("specialty_number"),
>>>>>>> gitlab-backend/master
                "stack": json.dumps(stack),
                "grade": grade,
                "exp": exp,
                "rmin": data.get("rate_min"),
                "rmax": data.get("rate_max"),
                "cur": data.get("currency") or "RUB",
                "loc": data.get("location"),
                "desc": data.get("description") or None,
                "orig": original_text,
                "emb": emb,
                "status": status,
                "hired_at": hired_at,
            },
        ).scalar_one()
    return str(sid)


def _upsert_registry_source(
    engine,
    *,
    specialist_id: str,
    source_url: str,
    locator: str,
    raw_text: str,
    source_meta: dict[str, Any],
) -> None:
<<<<<<< HEAD
    channel_id, message_id = _external_source_ids(source_url, locator)
    q = text(
        """
        INSERT INTO sources(
          entity_type, entity_id,
          channel_id, message_id,
          chat_title, sender_id, sender_name,
          message_url, source_type, raw_text,
          external_url, external_kind, external_locator, source_meta
        )
        VALUES (
          'specialist', :specialist_id,
          :channel_id, :message_id,
          'own_specialists_registry', NULL, NULL,
          :message_url, 'own_registry_sync', :raw_text,
          :external_url, 'own_registry', :external_locator, CAST(:source_meta AS jsonb)
        )
        ON CONFLICT(channel_id, message_id) DO UPDATE SET
          entity_id = EXCLUDED.entity_id,
          message_url = EXCLUDED.message_url,
          raw_text = EXCLUDED.raw_text,
          external_url = EXCLUDED.external_url,
          external_kind = EXCLUDED.external_kind,
          external_locator = EXCLUDED.external_locator,
          source_meta = EXCLUDED.source_meta
        """
    )
    with engine.begin() as c:
        c.execute(
            q,
            {
                "specialist_id": specialist_id,
                "channel_id": channel_id,
                "message_id": message_id,
                "message_url": source_url,
                "raw_text": raw_text,
                "external_url": source_url,
                "external_locator": locator,
                "source_meta": json.dumps(source_meta, ensure_ascii=False),
            },
        )
=======
    # audit/PRIORITY.md, С4 -- this used to hand-roll the same INSERT ...
    # ON CONFLICT SQL that insert_source() (app/use_cases/source_trace.py)
    # already implements. channel_id/message_id here are a content hash
    # (_external_source_ids), not a real Telegram message id, so
    # message_id_is_final=True skips insert_source's usual message_id*1000+idx
    # derivation; overwrite_on_conflict=True keeps this call's original
    # "each sync is the authoritative full state" semantics instead of
    # insert_source's default COALESCE-with-existing-row merge.
    channel_id, message_id = _external_source_ids(source_url, locator)
    insert_source(
        engine,
        entity_type="specialist",
        entity_id=specialist_id,
        channel_id=channel_id,
        message_id=message_id,
        chat_title="own_specialists_registry",
        sender_id=None,
        sender_name=None,
        message_url=source_url,
        raw_text=raw_text,
        source_type="own_registry_sync",
        external_url=source_url,
        external_kind="own_registry",
        external_locator=locator,
        source_meta=source_meta,
        message_id_is_final=True,
        overwrite_on_conflict=True,
    )
>>>>>>> gitlab-backend/master


async def sync_own_specialists_registry(
    engine,
    ollama: Any,
    source_fetcher: MCPSourceFetcherClient,
    *,
    source_url: str,
) -> dict[str, int]:
    ensure_own_specialists_registry_table(engine)
<<<<<<< HEAD
    res = await asyncio.to_thread(source_fetcher.fetch_url, source_url)
=======
    source_url = canonicalize_own_bench_source_url(source_url)
    previous_max_bytes = os.getenv("SOURCE_FETCHER_MAX_BYTES")
    previous_max_items = os.getenv("SOURCE_FETCHER_MAX_ITEMS")
    own_bench_max_bytes = max(
        int(os.getenv("SOURCE_FETCHER_MAX_BYTES", "0") or "0"),
        int(os.getenv("OWN_BENCH_SOURCE_FETCHER_MAX_BYTES", "25000000") or "25000000"),
    )
    own_bench_max_items = max(
        int(os.getenv("SOURCE_FETCHER_MAX_ITEMS", "0") or "0"),
        int(os.getenv("OWN_BENCH_SOURCE_FETCHER_MAX_ITEMS", "5000") or "5000"),
    )
    os.environ["SOURCE_FETCHER_MAX_BYTES"] = str(own_bench_max_bytes)
    os.environ["SOURCE_FETCHER_MAX_ITEMS"] = str(own_bench_max_items)
    try:
        res = await asyncio.to_thread(source_fetcher.fetch_url, source_url)
    finally:
        if previous_max_bytes is None:
            os.environ.pop("SOURCE_FETCHER_MAX_BYTES", None)
        else:
            os.environ["SOURCE_FETCHER_MAX_BYTES"] = previous_max_bytes
        if previous_max_items is None:
            os.environ.pop("SOURCE_FETCHER_MAX_ITEMS", None)
        else:
            os.environ["SOURCE_FETCHER_MAX_ITEMS"] = previous_max_items
>>>>>>> gitlab-backend/master
    if not res.ok:
        raise RuntimeError(res.error or "registry fetch failed")

    seen_keys: set[str] = set()
<<<<<<< HEAD
    stats = {"rows": 0, "saved": 0, "failed": 0, "deactivated": 0}
    existing_by_registry_key, existing_by_identity_key = _load_registry_bindings(engine, source_url)
=======
    baseline = _load_registry_sync_baseline(engine, source_url)
    fetched_rows = len(res.items or [])
    # Prefer currently active people. Historical totals alone must not block a
    # legitimate shrink of the sheet (they stay inflated by old duplicate keys).
    baseline_rows = int(baseline.get("active_ok_rows") or 0)
    if baseline_rows <= 0:
        baseline_rows = max(
            int(baseline.get("known_ok_rows") or 0),
            int(baseline.get("historical_bound_rows") or 0),
        )
    if _is_suspicious_partial_registry_fetch(fetched_rows, baseline_rows):
        restored_rows = _restore_registry_rows_after_partial_fetch(engine, source_url)
        raise RuntimeError(
            "own_bench_partial_fetch_guard: "
            f"fetched {fetched_rows} rows, previous known rows {baseline_rows}, restored rows {restored_rows}; previous registry preserved"
        )

    stats = {
        "rows": 0,
        "fetched_rows": fetched_rows,
        "previous_active_rows": int(baseline.get("active_ok_rows") or 0),
        "previous_known_rows": int(baseline.get("known_ok_rows") or 0),
        "previous_historical_rows": int(baseline.get("historical_bound_rows") or 0),
        "saved": 0,
        "failed": 0,
        "ignored": 0,
        "retained_on_error": 0,
        "deactivated": 0,
    }
    existing_by_registry_key, existing_by_identity_key, existing_by_locator = _load_registry_bindings(engine, source_url)
    resume_cache: dict[str, str] = {}
>>>>>>> gitlab-backend/master

    for idx, item in enumerate(res.items, start=1):
        raw_text = (getattr(item, "text", "") or "").strip()
        if not raw_text:
            continue
<<<<<<< HEAD
=======
        item_metadata = dict(getattr(item, "metadata", {}) or {})
        resume_url = _extract_registry_resume_url(item_metadata, raw_text)
        resume_text = await _load_registry_resume_text(source_fetcher, resume_url, resume_cache)
        enriched_raw_text = _compose_registry_resume_text(raw_text, resume_text, resume_url)
        if resume_url:
            item_metadata["resume_url"] = resume_url
            item_metadata["cv_url"] = resume_url
            for meta_key in ("structured_fields", "row_map"):
                meta_value = item_metadata.get(meta_key)
                if isinstance(meta_value, dict):
                    meta_value.setdefault("resume_url", resume_url)
                    meta_value.setdefault("cv_url", resume_url)
>>>>>>> gitlab-backend/master
        locator = _registry_locator(item, idx)
        registry_key = _registry_key(source_url, locator)
        seen_keys.add(registry_key)
        stats["rows"] += 1

        try:
<<<<<<< HEAD
            normalized = normalize_short_bench_line(raw_text)
            pre = preprocess_for_llm(normalized, kind="BENCH")
            if str(os.getenv("OWN_BENCH_FAST_PARSE", "")).strip().lower() in ("1", "true", "yes", "on"):
                specialist = build_fallback_specialist_item(pre)
            else:
                raw = await ollama.chat(SPECIALIST_EXTRACTION_PROMPT_V2, pre.text, num_predict=1200)
                data = _safe_json_loads(raw)
                items = (data or {}).get("items", [])
                specialist = items[0] if items else build_fallback_specialist_item(pre)
            specialist["is_available"] = resolve_specialist_is_available(specialist, raw_text)
            identity_key = _build_registry_identity_key(source_url, raw_text, specialist, locator)
            status = "active" if bool(specialist.get("is_available", True)) else "hired"
            if str(os.getenv("SKIP_EMBEDDINGS", "")).strip().lower() in ("1", "true", "yes", "on"):
                emb = []
            else:
                emb = ollama.embed(build_search_text(specialist))
            previous_binding = existing_by_registry_key.get(registry_key) or existing_by_identity_key.get(identity_key)
            specialist_id = _upsert_internal_specialist(
                engine,
                specialist,
                raw_text,
=======
            if _is_registry_row_hidden(raw_text):
                previous_binding = _resolve_registry_binding(
                    registry_key=registry_key,
                    identity_key=None,
                    locator=locator,
                    source_url=source_url,
                    existing_by_registry_key=existing_by_registry_key,
                    existing_by_identity_key=existing_by_identity_key,
                    existing_by_locator=existing_by_locator,
                )
                retained_specialist_id = previous_binding.specialist_id if previous_binding else None
                _upsert_registry_row(
                    engine,
                    registry_key=registry_key,
                    identity_key=None,
                    source_url=source_url,
                    locator=locator,
                    raw_text=raw_text,
                    parsed_payload=None,
                    specialist_id=retained_specialist_id,
                    parse_status="ignored",
                    last_error="hidden_registry_row",
                    is_active=False,
                )
                _deactivate_unbound_internal_specialist(engine, retained_specialist_id)
                stats["ignored"] += 1
                continue

            normalized = normalize_short_bench_line(enriched_raw_text)
            pre = preprocess_for_llm(normalized, kind="BENCH")
            specialist, parse_warning = await _extract_registry_specialist_payload(ollama, pre, enriched_raw_text)
            specialist = _enrich_specialist_with_resume(specialist, resume_url=resume_url, resume_text=resume_text)
            specialist = _ground_registry_payload_in_row(
                specialist,
                metadata=item_metadata,
                raw_text=raw_text,
                resume_url=resume_url,
            )
            if parse_warning:
                specialist["parse_warning"] = parse_warning
            if not resume_url and specialist_hide_reason(specialist.get("description"), enriched_raw_text):
                previous_binding = _resolve_registry_binding(
                    registry_key=registry_key,
                    identity_key=None,
                    locator=locator,
                    source_url=source_url,
                    raw_text=raw_text,
                    payload=specialist,
                    existing_by_registry_key=existing_by_registry_key,
                    existing_by_identity_key=existing_by_identity_key,
                    existing_by_locator=existing_by_locator,
                )
                retained_specialist_id = previous_binding.specialist_id if previous_binding else None
                _upsert_registry_row(
                    engine,
                    registry_key=registry_key,
                    identity_key=None,
                    source_url=source_url,
                    locator=locator,
                    raw_text=raw_text,
                    parsed_payload=specialist,
                    specialist_id=retained_specialist_id,
                    parse_status="ignored",
                    last_error="no_cv_link",
                    is_active=False,
                )
                _deactivate_unbound_internal_specialist(engine, retained_specialist_id)
                stats["ignored"] += 1
                continue
            if _is_registry_row_hidden(raw_text, specialist):
                previous_binding = _resolve_registry_binding(
                    registry_key=registry_key,
                    identity_key=None,
                    locator=locator,
                    source_url=source_url,
                    raw_text=raw_text,
                    payload=specialist,
                    existing_by_registry_key=existing_by_registry_key,
                    existing_by_identity_key=existing_by_identity_key,
                    existing_by_locator=existing_by_locator,
                )
                retained_specialist_id = previous_binding.specialist_id if previous_binding else None
                _upsert_registry_row(
                    engine,
                    registry_key=registry_key,
                    identity_key=None,
                    source_url=source_url,
                    locator=locator,
                    raw_text=raw_text,
                    parsed_payload=specialist,
                    specialist_id=retained_specialist_id,
                    parse_status="ignored",
                    last_error="hidden_registry_row",
                    is_active=False,
                )
                _deactivate_unbound_internal_specialist(engine, retained_specialist_id)
                stats["ignored"] += 1
                continue
            if not _is_registry_specialist_candidate(raw_text, specialist):
                previous_binding = _resolve_registry_binding(
                    registry_key=registry_key,
                    identity_key=None,
                    locator=locator,
                    source_url=source_url,
                    raw_text=raw_text,
                    payload=specialist,
                    existing_by_registry_key=existing_by_registry_key,
                    existing_by_identity_key=existing_by_identity_key,
                    existing_by_locator=existing_by_locator,
                )
                retained_specialist_id = previous_binding.specialist_id if previous_binding else None
                if retained_specialist_id:
                    _mark_registry_row_sync_error(engine, registry_key, "not_a_grounded_specialist_row")
                    stats["retained_on_error"] += 1
                    continue
                _upsert_registry_row(
                    engine,
                    registry_key=registry_key,
                    identity_key=None,
                    source_url=source_url,
                    locator=locator,
                    raw_text=raw_text,
                    parsed_payload=specialist,
                    specialist_id=retained_specialist_id,
                    parse_status="ignored",
                    last_error="not_a_grounded_specialist_row",
                    is_active=False,
                )
                _deactivate_unbound_internal_specialist(engine, retained_specialist_id)
                stats["ignored"] += 1
                continue
            specialist["is_available"] = resolve_specialist_is_available(specialist, raw_text)
            identity_key = _build_registry_identity_key(source_url, raw_text, specialist, locator)
            status = "active" if specialist["is_available"] else "hired"
            emb, embedding_warning = await _embed_registry_specialist_payload(ollama, specialist)
            if embedding_warning:
                specialist["embedding_warning"] = embedding_warning
            previous_binding = _resolve_registry_binding(
                registry_key=registry_key,
                identity_key=identity_key,
                locator=locator,
                source_url=source_url,
                raw_text=raw_text,
                payload=specialist,
                existing_by_registry_key=existing_by_registry_key,
                existing_by_identity_key=existing_by_identity_key,
                existing_by_locator=existing_by_locator,
            )
            specialist_id = _upsert_internal_specialist(
                engine,
                specialist,
                enriched_raw_text,
>>>>>>> gitlab-backend/master
                emb,
                status,
                identity_key=identity_key,
            )
            _upsert_registry_row(
                engine,
                registry_key=registry_key,
                identity_key=identity_key,
                source_url=source_url,
                locator=locator,
                raw_text=raw_text,
                parsed_payload=specialist,
                specialist_id=specialist_id,
                parse_status="ok",
                last_error=None,
<<<<<<< HEAD
            )
            existing_binding = RegistryBinding(registry_key=registry_key, identity_key=identity_key, specialist_id=specialist_id)
            existing_by_registry_key[registry_key] = existing_binding
            existing_by_identity_key[identity_key] = existing_binding
=======
                is_active=True,
            )
            existing_binding = RegistryBinding(
                registry_key=registry_key,
                identity_key=identity_key,
                specialist_id=specialist_id,
                locator=locator,
            )
            existing_by_registry_key[registry_key] = existing_binding
            existing_by_identity_key[identity_key] = existing_binding
            existing_by_locator[locator] = existing_binding
>>>>>>> gitlab-backend/master
            if previous_binding and previous_binding.registry_key != registry_key:
                _deactivate_registry_row(engine, previous_binding.registry_key, previous_binding.specialist_id)
            if previous_binding and previous_binding.registry_key == registry_key and previous_binding.specialist_id != specialist_id:
                _deactivate_unbound_internal_specialist(engine, previous_binding.specialist_id)
            _upsert_registry_source(
                engine,
                specialist_id=specialist_id,
                source_url=source_url,
                locator=locator,
                raw_text=raw_text,
                source_meta=_build_registry_source_meta(
                    {
<<<<<<< HEAD
                        **(getattr(item, "metadata", {}) or {}),
=======
                        **item_metadata,
>>>>>>> gitlab-backend/master
                        "registry_key": registry_key,
                        "identity_key": identity_key,
                        "locator": locator,
                    },
                    source_url=source_url,
                    locator=locator,
                    specialist_name=_resolve_registry_specialist_name(raw_text, specialist),
                ),
            )
            stats["saved"] += 1
        except Exception as e:
            log.warning("Own specialist row sync failed locator=%s error=%s", locator, type(e).__name__)
<<<<<<< HEAD
=======
            previous_binding = _resolve_registry_binding(
                registry_key=registry_key,
                identity_key=None,
                locator=locator,
                source_url=source_url,
                existing_by_registry_key=existing_by_registry_key,
                existing_by_identity_key=existing_by_identity_key,
                existing_by_locator=existing_by_locator,
            )
            retained_specialist_id = previous_binding.specialist_id if previous_binding else None
            if retained_specialist_id:
                _mark_registry_row_sync_error(
                    engine,
                    previous_binding.registry_key if previous_binding else registry_key,
                    f"{type(e).__name__}: {e}",
                )
                stats["failed"] += 1
                stats["retained_on_error"] += 1
                continue
>>>>>>> gitlab-backend/master
            _upsert_registry_row(
                engine,
                registry_key=registry_key,
                identity_key=None,
                source_url=source_url,
                locator=locator,
                raw_text=raw_text,
                parsed_payload=None,
<<<<<<< HEAD
                specialist_id=None,
                parse_status="failed",
                last_error=f"{type(e).__name__}: {e}",
            )
            stats["failed"] += 1

    stale_keys = set(existing_by_registry_key) - seen_keys
    for registry_key in stale_keys:
        _deactivate_registry_row(engine, registry_key, existing_by_registry_key[registry_key].specialist_id)
=======
                specialist_id=retained_specialist_id,
                parse_status="failed",
                last_error=f"{type(e).__name__}: {e}",
                is_active=False,
            )
            _deactivate_unbound_internal_specialist(engine, retained_specialist_id)
            stats["failed"] += 1

    stale_keys = set(existing_by_registry_key) - seen_keys
    stats["retained_missing"] = 0
    for registry_key in stale_keys:
        binding = existing_by_registry_key.get(registry_key)
        _deactivate_registry_row(
            engine,
            registry_key,
            binding.specialist_id if binding else None,
        )
>>>>>>> gitlab-backend/master
        stats["deactivated"] += 1

    with engine.begin() as c:
        active_rows = c.execute(
            text(
                """
                SELECT COUNT(*)
                FROM own_specialists_registry
                WHERE source_url = :source_url AND is_active = TRUE
<<<<<<< HEAD
=======
                  AND specialist_id IS NOT NULL
>>>>>>> gitlab-backend/master
                """
            ),
            {"source_url": source_url},
        ).scalar_one()
    stats["active_rows"] = int(active_rows or 0)

    return stats
