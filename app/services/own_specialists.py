from __future__ import annotations

import asyncio
import hashlib
import inspect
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
from app.services.availability import resolve_specialist_is_available
from app.services.grade_catalog import normalize_grade
from app.services.link_extraction import extract_external_urls
from app.services.role_catalog import default_rate_for_role_mapping, ensure_specialty_catalog, load_role_dictionary, map_role

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RegistryBinding:
    registry_key: str
    identity_key: str | None
    specialist_id: str | None


def ensure_own_specialists_registry_table(engine) -> None:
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
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS locator VARCHAR(255)",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS raw_text TEXT",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS parsed_payload JSONB",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS parse_status VARCHAR(20) NOT NULL DEFAULT 'pending'",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS last_error TEXT",
        "ALTER TABLE own_specialists_registry ADD COLUMN IF NOT EXISTS last_synced_at TIMESTAMPTZ",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS is_internal BOOLEAN DEFAULT FALSE",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS specialty_number INTEGER",
    ]
    with engine.begin() as c:
        for q in ddl:
            c.execute(text(q))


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
_RESUME_ROLE_LABEL_RE = re.compile(
    r"(?im)^(?:основной\s+стек|стек|stack|роль|role|специализация|profile)\s*[:\-]\s*(.+?)\s*$"
)


def _extract_registry_resume_url(metadata: dict[str, Any], raw_text: str, payload: dict[str, Any] | None = None) -> str:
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
        "column 1",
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
            if candidate:
                return candidate
    return "-"


_INVALID_NAME_VALUES = {"-", "—", "null", "none", "unknown", "n/a"}
_ROLE_LIKE_NAME_RE = re.compile(
    r"(?i)\b("
    r"developer|engineer|designer|manager|architect|analyst|consultant|specialist|candidate|"
    r"разработчик|дизайнер|менеджер|архитектор|аналитик|специалист|кандидат|"
    r"frontend|backend|fullstack|qa|devops|python|java|react|flutter|android|ios|mobile|middle|senior|junior|lead|sap|abap|1c|1с"
    r")\b"
)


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
    if not candidate:
        return "-"
    if candidate.lower() in _INVALID_NAME_VALUES:
        return "-"
    if role and candidate.casefold() == str(role).strip().casefold():
        return "-"
    if any(ch.isdigit() for ch in candidate):
        return "-"
    if _ROLE_LIKE_NAME_RE.search(candidate):
        return "-"
    if raw_text is not None and not _is_registry_name_grounded(candidate, raw_text):
        return "-"
    return candidate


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


def _is_registry_row_hidden(raw_text: str, payload: dict[str, Any] | None = None) -> bool:
    payload = payload or {}
    values = [raw_text]
    for key in ("status", "availability", "comment", "comments", "note", "notes"):
        value = payload.get(key)
        if isinstance(value, list):
            values.extend(str(item or "") for item in value)
        else:
            values.append(str(value or ""))
    text_value = "\n".join(values)
    if not text_value.strip():
        return False
    normalized = re.sub(r"\s+", " ", text_value.casefold())
    return bool(_HIDDEN_REGISTRY_ROW_RE.search(text_value)) or any(marker in normalized for marker in _HIDDEN_REGISTRY_ROW_MARKERS)


def _resolve_registry_specialist_name(raw_text: str, payload: dict[str, Any]) -> str:
    from_text = _extract_registry_specialist_name(raw_text)
    if from_text != "-":
        return from_text
    from_payload = _extract_registry_specialist_name_from_payload(payload, role=payload.get("role"), raw_text=raw_text)
    if from_payload != "-":
        return from_payload
    return "-"


def _build_registry_identity_key(source_url: str, raw_text: str, payload: dict[str, Any], locator: str) -> str:
    name = _normalize_identity_part(_resolve_registry_specialist_name(raw_text, payload))
    role = _normalize_identity_part((payload or {}).get("role"))
    stack_tokens = _normalize_identity_stack_tokens((payload or {}).get("stack") or [])
    contact_tokens = _extract_registry_contact_tokens(raw_text, payload)

    identity_parts = [f"source={_normalize_identity_part(source_url)}"]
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
        "Column 1",
        "column 1",
        "\u0418\u043c\u044f",
        "\u0424\u0418\u041e",
    )
    for view in views:
        for key in keys:
            candidate = str(view.get(key) or "").strip()
            if (
                candidate
                and candidate.casefold() not in _INVALID_NAME_VALUES
                and not any(ch.isdigit() for ch in candidate)
                and not _ROLE_LIKE_NAME_RE.search(candidate)
            ):
                return candidate
    return "-"


def _build_registry_source_meta(source_meta: dict[str, Any], *, source_url: str, locator: str, specialist_name: str) -> dict[str, Any]:
    out = dict(source_meta or {})
    out["manager_name"] = "-"
    out["source_kind"] = "file"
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
    is_active: bool = True,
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
          :is_active,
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
          is_active = EXCLUDED.is_active,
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
                "is_active": is_active,
            },
        )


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


def _load_registry_sync_baseline(engine, source_url: str) -> dict[str, int]:
    q = text(
        """
        SELECT
          COUNT(*) FILTER (
            WHERE is_active = TRUE
              AND COALESCE(parse_status, '') = 'ok'
              AND specialist_id IS NOT NULL
          ) AS active_ok_rows,
          COUNT(*) FILTER (
            WHERE COALESCE(parse_status, '') = 'ok'
              AND specialist_id IS NOT NULL
          ) AS known_ok_rows,
          COUNT(*) FILTER (
            WHERE specialist_id IS NOT NULL
              AND COALESCE(last_error, '') <> 'hidden_registry_row'
          ) AS historical_bound_rows
        FROM own_specialists_registry
        WHERE source_url = :source_url
        """
    )
    with engine.begin() as c:
        row = c.execute(q, {"source_url": source_url}).mappings().first() or {}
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
    q = text(
        """
        WITH restored_registry AS (
          UPDATE own_specialists_registry
          SET is_active = TRUE,
              parse_status = 'ok',
              last_error = NULL,
              updated_at = NOW()
          WHERE source_url = :source_url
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
        rows = c.execute(q, {"source_url": source_url}).mappings().all()
    return len(rows)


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
    for row in rows:
        binding = RegistryBinding(
            registry_key=str(row["registry_key"]),
            identity_key=(str(row["identity_key"]) if row.get("identity_key") else None),
            specialist_id=(str(row["specialist_id"]) if row.get("specialist_id") else None),
        )
        by_registry_key[binding.registry_key] = binding
        if binding.identity_key and binding.identity_key not in by_identity_key:
            by_identity_key[binding.identity_key] = binding
    return by_registry_key, by_identity_key


def _deactivate_registry_row(engine, registry_key: str, specialist_id: str | None) -> None:
    with engine.begin() as c:
        c.execute(
            text(
                """
                UPDATE own_specialists_registry
                SET is_active = FALSE, updated_at = NOW()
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
    data = dict(data or {})
    role = data.get("role") or "Unknown"
    stack = data.get("stack") or []
    role_entries = load_role_dictionary(engine)
    ensure_specialty_catalog(engine, role_entries)
    role_mapping = map_role(
        role_entries,
        role=role,
        description=" ".join(str(part or "") for part in [data.get("description"), original_text] if part),
        stack=stack,
    )
    if role_mapping.get("role_mapped") and role_mapping.get("canonical_role"):
        role = str(role_mapping["canonical_role"]).strip()
        data["role"] = role
        if not stack:
            stack = [role]
            data["stack"] = stack
    else:
        role = "Unknown"
        data["role"] = role
        status = "hidden"
    grade = data.get("grade")
    grade = normalize_grade(grade)
    data["grade"] = grade
    data["specialty_number"] = role_mapping.get("specialty_number")
    if not data.get("rate_min") and not data.get("rate_max"):
        default_rate = default_rate_for_role_mapping(role_entries, role_mapping, grade)
        if default_rate:
            data["rate_max"] = default_rate
    if role == "Unknown" or not grade or not (data.get("rate_min") or data.get("rate_max")):
        status = "hidden"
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
          synthetic_id, role, specialty_number, stack, grade, experience_years,
          rate_min, rate_max, currency, location,
          description, original_text, embedding, status, expires_at, hired_at, is_internal
        )
        VALUES (
          :syn, :role, :specialty_number, CAST(:stack AS jsonb), :grade, :exp,
          :rmin, :rmax, :cur, :loc,
          :desc, :orig,
          CAST(:emb AS vector),
          :status,
          NULL,
          :hired_at,
          TRUE
        )
        ON CONFLICT(synthetic_id) DO UPDATE SET
          role = EXCLUDED.role,
          specialty_number = EXCLUDED.specialty_number,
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
          expires_at = NULL,
          hired_at = EXCLUDED.hired_at,
          is_internal = TRUE,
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
                "specialty_number": data.get("specialty_number"),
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


async def sync_own_specialists_registry(
    engine,
    ollama: Any,
    source_fetcher: MCPSourceFetcherClient,
    *,
    source_url: str,
) -> dict[str, int]:
    ensure_own_specialists_registry_table(engine)
    previous_max_bytes = os.getenv("SOURCE_FETCHER_MAX_BYTES")
    own_bench_max_bytes = max(
        int(os.getenv("SOURCE_FETCHER_MAX_BYTES", "0") or "0"),
        int(os.getenv("OWN_BENCH_SOURCE_FETCHER_MAX_BYTES", "25000000") or "25000000"),
    )
    os.environ["SOURCE_FETCHER_MAX_BYTES"] = str(own_bench_max_bytes)
    try:
        res = await asyncio.to_thread(source_fetcher.fetch_url, source_url)
    finally:
        if previous_max_bytes is None:
            os.environ.pop("SOURCE_FETCHER_MAX_BYTES", None)
        else:
            os.environ["SOURCE_FETCHER_MAX_BYTES"] = previous_max_bytes
    if not res.ok:
        raise RuntimeError(res.error or "registry fetch failed")

    seen_keys: set[str] = set()
    baseline = _load_registry_sync_baseline(engine, source_url)
    fetched_rows = len(res.items or [])
    baseline_rows = max(
        int(baseline.get("active_ok_rows") or 0),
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
    existing_by_registry_key, existing_by_identity_key = _load_registry_bindings(engine, source_url)
    resume_cache: dict[str, str] = {}

    for idx, item in enumerate(res.items, start=1):
        raw_text = (getattr(item, "text", "") or "").strip()
        if not raw_text:
            continue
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
        locator = _registry_locator(item, idx)
        registry_key = _registry_key(source_url, locator)
        seen_keys.add(registry_key)
        stats["rows"] += 1

        try:
            if _is_registry_row_hidden(raw_text):
                previous_binding = existing_by_registry_key.get(registry_key)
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
            if parse_warning:
                specialist["parse_warning"] = parse_warning
            if _is_registry_row_hidden(raw_text, specialist):
                previous_binding = existing_by_registry_key.get(registry_key)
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
                previous_binding = existing_by_registry_key.get(registry_key)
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
            previous_binding = existing_by_registry_key.get(registry_key) or existing_by_identity_key.get(identity_key)
            specialist_id = _upsert_internal_specialist(
                engine,
                specialist,
                enriched_raw_text,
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
                is_active=True,
            )
            existing_binding = RegistryBinding(registry_key=registry_key, identity_key=identity_key, specialist_id=specialist_id)
            existing_by_registry_key[registry_key] = existing_binding
            existing_by_identity_key[identity_key] = existing_binding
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
                        **item_metadata,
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
            previous_binding = existing_by_registry_key.get(registry_key)
            retained_specialist_id = previous_binding.specialist_id if previous_binding else None
            if retained_specialist_id:
                _mark_registry_row_sync_error(engine, registry_key, f"{type(e).__name__}: {e}")
                stats["failed"] += 1
                stats["retained_on_error"] += 1
                continue
            _upsert_registry_row(
                engine,
                registry_key=registry_key,
                identity_key=None,
                source_url=source_url,
                locator=locator,
                raw_text=raw_text,
                parsed_payload=None,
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
        stats["deactivated"] += 1

    with engine.begin() as c:
        active_rows = c.execute(
            text(
                """
                SELECT COUNT(*)
                FROM own_specialists_registry
                WHERE source_url = :source_url AND is_active = TRUE
                  AND specialist_id IS NOT NULL
                """
            ),
            {"source_url": source_url},
        ).scalar_one()
    stats["active_rows"] = int(active_rows or 0)

    return stats
