from __future__ import annotations

import asyncio
import csv
from dataclasses import replace
import json
from pathlib import Path
import re
import sys
import uuid

from fastapi import APIRouter, BackgroundTasks, HTTPException
import requests
from sqlalchemy import text
from telethon import TelegramClient

from app.config import get_settings as get_legacy_settings
from app.db.repo import build_search_text
from app.collectors.tg_collector.collector import TelethonCollector, _botapi_channel_id_from_telethon_entity_id
from app.collectors.tg_collector.db import ensure_schema
from app.collectors.tg_collector.settings import Settings as CollectorSettings
from app.services.app_settings import (
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    PARTNER_COMPANIES_SOURCE_URL_KEY,
    PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    get_effective_setting,
    get_json_list_setting,
    get_setting,
    OWN_BENCH_DEFAULT_URL,
)
from app.services.partner_companies import extract_partner_company_sources_from_sheet
from app.services.audit_log import write_audit_event
from app.services.own_specialists import ensure_own_specialists_registry_table
from app.services.vacancy_lifecycle import VACANCY_TTL_BUSINESS_DAYS, resolve_vacancy_expiration_action
from app.utils.telegram_proxy import get_telegram_requests_proxies
from app.use_cases import imports as import_use_cases
from app.use_cases import extraction as extraction_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases.dashboard import load_dashboard_activity
from app.use_cases.dev_seed import seed_demo_data
from app.use_cases.jobs import (
    JobRecord,
    complete_job,
    enqueue_own_bench_sync,
    enqueue_partner_companies_sync,
    execute_job,
    fail_job,
    get_job,
    get_job_counts,
)
from app.use_cases.entities import _repair_text_value, list_specialists, list_vacancies
from app.use_cases.own_bench import get_sync_status
from app.use_cases.source_trace import list_recent_imports, list_recent_sources
from backend.app.api.schemas import (
    AdminOverviewResponse,
    ExportSaveRequest,
    ExportSaveResponse,
    FullRefreshResponse,
    ImportEntityRef,
    ImportJobAcceptedResponse,
    MatchingRebuildResponse,
    PartnerBenchSourceItem,
    PartnerBenchSourceListResponse,
    VacancyStatusReconcileResponse,
    TelegramChannelItem,
    TelegramChannelListResponse,
    TelegramChannelUpsertRequest,
    TelegramImportResponse,
)
from backend.app.api.deps import get_ollama_client, get_repo, get_source_fetcher
from backend.app.db.session import get_engine, ping_db

router = APIRouter()
_EXPORTS_DIR = Path("C:/elm/autohant/exports")

_TG_USERNAME_RE = re.compile(r"(?:https?://)?t\.me/(?P<username>[A-Za-z0-9_]{5,})/?", re.IGNORECASE)
_VACANCY_CLOSED_MARKERS = (
    "закрыт",
    "закрыта",
    "закрыто",
    "закрыты",
    "вакансия закрыта",
    "позиция закрыта",
    "продолжаем поиск кандидатов",
    "closed",
    "on hold",
    "на стопе",
    "неактуально",
    "в архиве",
)


_VACANCY_NOISE_MARKERS = (
    "\u0430\u043a\u0442\u0443\u0430\u043b\u044c\u043d\u044b\u0435 \u0437\u0430\u043f\u0440\u043e\u0441\u044b",
    "\u043a\u043b\u044e\u0447\u0435\u0432\u044b\u043c \u0437\u0430\u043a\u0430\u0437\u0447\u0438\u043a\u0430\u043c",
    "\u043d\u0435 \u0441\u043c\u043e\u0442\u0440\u0438\u043c \u043f\u0435\u0440\u0435\u043a\u0443\u043f",
    "\u0441 \u043a\u0435\u043c \u0432\u044b \u043d\u0435 \u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0440\u0430\u0431\u043e\u0442\u0430\u0435\u0442\u0435 \u043d\u0430\u043f\u0440\u044f\u043c\u0443\u044e",
    "\u0432\u0438\u0434\u043e\u0441\u0438\u043a\u043e\u0432 \u043d\u0435\u0442",
    "\u0434\u0430\u0439\u0442\u0435 \u0440\u0435\u0430\u043a\u0446\u0438\u044e",
    "\u0437\u0430\u0431\u044b\u043b \u0441\u043f\u0440\u043e\u0441\u0438\u0442\u044c",
    "\u0438\u043b\u0438 \u0442\u0430\u043a \u043b\u0443\u0447\u0448\u0435",
    "\u0430 \u0432\u044b \u0432\u043e\u043e\u0431\u0449\u0435 \u0437\u0430\u043c\u0435\u0442\u0438\u043b\u0438",
)


def _run_async_compatible(coro):
    if sys.platform.startswith("win") and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro)


def _execute_admin_job_inline(engine, job: JobRecord, *, event_prefix: str) -> JobRecord:
    try:
        result = execute_job(
            engine,
            job,
            repo=get_repo(),
            ollama=get_ollama_client(),
            source_fetcher=get_source_fetcher(),
        )
        complete_job(engine, job.id, result)
        refreshed = get_job(engine, job.id) or replace(job, status="completed", result=result, error=None)
        write_audit_event(
            engine,
            event_type=f"{event_prefix}.completed_inline",
            entity_type="job",
            entity_id=job.id,
            payload={"kind": job.kind, "result": result},
        )
        return refreshed
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        fail_job(engine, job.id, error=error, retryable=False)
        refreshed = get_job(engine, job.id) or replace(job, status="failed", error=error)
        write_audit_event(
            engine,
            event_type=f"{event_prefix}.failed_inline",
            entity_type="job",
            entity_id=job.id,
            payload={"kind": job.kind, "error": error},
        )
        return refreshed


def _normalize_vacancy_text(value: object) -> str:
    repaired = _repair_text_value(value)
    base = repaired or str(value or "").strip()
    return base.lower()


def _extract_struck_segments(raw_text: str, raw_entities: object) -> list[tuple[int, str]]:
    if not raw_text or not raw_entities:
        return []
    entities = raw_entities
    if isinstance(raw_entities, str):
        try:
            entities = json.loads(raw_entities)
        except Exception:
            return []
    if not isinstance(entities, list):
        return []

    struck: list[tuple[int, str]] = []
    for entity in entities:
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
            struck.append((offset, segment))
    return struck


def _looks_closed_by_strikethrough(raw_text: object, raw_entities: object) -> tuple[bool, str]:
    text_value = str(raw_text or "")
    struck = _extract_struck_segments(text_value, raw_entities)
    if not struck:
        return False, ""

    total_struck_chars = sum(len(segment) for _, segment in struck)
    combined = _normalize_vacancy_text("\n".join(segment for _, segment in struck))
    if any(marker in combined for marker in _VACANCY_CLOSED_MARKERS):
        return True, "telegram_strikethrough:closed_marker"
    if any(offset <= 220 and len(segment) >= 8 for offset, segment in struck):
        return True, "telegram_strikethrough:header"
    if total_struck_chars >= 30:
        return True, "telegram_strikethrough:length"
    return False, ""


def _looks_closed_vacancy(raw_text: object, source_meta: object, raw_entities: object = None) -> tuple[bool, str]:
    struck_closed, struck_reason = _looks_closed_by_strikethrough(raw_text, raw_entities)
    if struck_closed:
        return True, struck_reason

    normalized = _normalize_vacancy_text(raw_text)
    if any(marker in normalized for marker in _VACANCY_NOISE_MARKERS):
        return True, "invalid_vacancy:noise"
    if any(marker in normalized for marker in _VACANCY_CLOSED_MARKERS):
        return True, "text_marker"

    parsed_meta: dict[str, object] = {}
    if isinstance(source_meta, dict):
        parsed_meta = source_meta
    else:
        try:
            parsed_meta = json.loads(str(source_meta or "").strip() or "{}")
        except Exception:
            parsed_meta = {}

    if parsed_meta.get("closed_by_telegram_formatting") or parsed_meta.get("closure_signal"):
        return True, str(parsed_meta.get("closure_signal") or "telegram_formatting")

    return False, ""


def _normalize_telegram_ref(value: str | None) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    match = _TG_USERNAME_RE.search(raw)
    if match:
        return str(match.group("username") or "").strip().lstrip("@")
    return raw.lstrip("@").strip()


def _safe_export_filename(value: str) -> str:
    raw = str(value or "").strip() or "export.csv"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw)
    if not safe.lower().endswith(".csv"):
        safe = f"{safe}.csv"
    return safe


async def _resolve_telegram_channel_payload(payload: TelegramChannelUpsertRequest) -> dict[str, object]:
    telegram_id = payload.telegram_id
    username = _normalize_telegram_ref(payload.username or payload.channel_ref)
    resolved_title = str(payload.title or "").strip()

    if telegram_id is not None and resolved_title:
        return {
            "telegram_id": telegram_id,
            "title": resolved_title,
            "username": username or None,
            "source_kind": payload.source_kind,
            "is_active": payload.is_active,
        }

    if telegram_id is None and not username:
        raise HTTPException(status_code=400, detail="telegram_id_or_username_required")

    settings = CollectorSettings.load()
    client = TelegramClient(settings.tg_session_name, settings.tg_api_id, settings.tg_api_hash)
    await client.connect()
    try:
        entity = await client.get_entity(username or telegram_id)
    except Exception:
        entity = None
    finally:
        await client.disconnect()

    if entity is None and username:
        bot_token = str(get_legacy_settings().BOT_TOKEN or "").strip()
        if bot_token:
            try:
                response = requests.get(
                    f"https://api.telegram.org/bot{bot_token}/getChat",
                    params={"chat_id": f"@{username}"},
                    proxies=get_telegram_requests_proxies(),
                    timeout=20,
                )
                payload_json = response.json() if response.content else {}
            except Exception as exc:
                raise HTTPException(status_code=400, detail=f"telegram_channel_resolve_failed: {exc}") from exc
            result = payload_json.get("result") if isinstance(payload_json, dict) else None
            if isinstance(result, dict) and result.get("id"):
                resolved_telegram_id = int(result["id"])
                resolved_title = resolved_title or str(
                    result.get("title") or result.get("username") or username or resolved_telegram_id
                ).strip()
                resolved_username = str(result.get("username") or username or "").strip() or None
                return {
                    "telegram_id": resolved_telegram_id,
                    "title": resolved_title,
                    "username": resolved_username,
                    "source_kind": payload.source_kind,
                    "is_active": payload.is_active,
                }
        raise HTTPException(status_code=400, detail="telegram_channel_resolve_failed")

    resolved_entity_id = int(getattr(entity, "id", 0) or 0)
    if not resolved_entity_id:
        raise HTTPException(status_code=400, detail="telegram_channel_resolve_empty_id")
    resolved_telegram_id = (
        _botapi_channel_id_from_telethon_entity_id(resolved_entity_id)
        if bool(getattr(entity, "broadcast", False)) or bool(getattr(entity, "megagroup", False))
        else resolved_entity_id
    )
    resolved_username = str(getattr(entity, "username", None) or username or "").strip() or None
    if not resolved_title:
        resolved_title = str(
            getattr(entity, "title", None)
            or getattr(entity, "first_name", None)
            or resolved_username
            or resolved_telegram_id
        ).strip()
    return {
        "telegram_id": resolved_telegram_id,
        "title": resolved_title,
        "username": resolved_username,
        "source_kind": payload.source_kind,
        "is_active": payload.is_active,
    }


def _norm_role_tokens(value: object) -> set[str]:
    raw = str(value or "").strip().lower()
    if not raw:
        return set()
    cleaned = "".join(ch if ch.isalnum() else " " for ch in raw)
    return {token for token in cleaned.split() if len(token) >= 3}


def _fallback_rank_specialists(vacancy: dict[str, object], specialists: list[dict[str, object]]) -> list[dict[str, object]]:
    ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, [dict(item) for item in specialists])
    return ranked_hits[:20]


def _parse_embedding_text(value: object) -> list[float]:
    raw = str(value or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [float(item) for item in parsed]
    except Exception:
        return []
    return []


def _load_counts(engine) -> dict[str, int]:
    own_url = get_effective_setting(
        engine,
        OWN_BENCH_SOURCE_URL_KEY,
        "OWN_BENCH_SOURCE_URL",
        OWN_BENCH_DEFAULT_URL,
    )
    visible_specialist_filter = matching_use_cases._visible_specialist_filter_sql("s")
    active_vacancy_filter = matching_use_cases._active_vacancy_filter_sql("v")
    query = text(
        f"""
        SELECT
          (
            SELECT COUNT(*)
            FROM vacancies v
            WHERE {active_vacancy_filter}
          ) AS vacancies,
          (
            SELECT COUNT(*)
            FROM specialists s
            WHERE {visible_specialist_filter}
          ) AS specialists,
          (
            SELECT COUNT(*)
            FROM matches m
            JOIN vacancies v ON v.id = m.vacancy_id
            JOIN specialists s ON s.id = m.specialist_id
            WHERE {active_vacancy_filter}
              AND {visible_specialist_filter}
          ) AS matches,
          (SELECT COUNT(*) FROM sources) AS sources
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query, {"own_url": own_url}).mappings().first()
    return {
        "vacancies": int(row["vacancies"] or 0),
        "specialists": int(row["specialists"] or 0),
        "matches": int(row["matches"] or 0),
        "sources": int(row["sources"] or 0),
    }


def _merge_hits_by_id(*hit_groups: list[dict[str, object]]) -> list[dict[str, object]]:
    merged: dict[str, dict[str, object]] = {}
    for hits in hit_groups:
        for hit in hits:
            hit_id = str(hit.get("id") or "").strip()
            if hit_id and hit_id not in merged:
                merged[hit_id] = dict(hit)
    return list(merged.values())


def _stack_values_for_filter(item: dict[str, object]) -> list[str]:
    raw_stack = item.get("stack") or []
    if isinstance(raw_stack, str):
        raw_stack = [raw_stack]
    values = [str(item.get("role") or ""), str(item.get("description") or ""), str(item.get("original_text") or "")]
    values.extend(str(value or "") for value in raw_stack if str(value or "").strip())
    return values


def _profile_for_filter(item: dict[str, object], *, entity_kind: str) -> dict[str, list[str]]:
    return matching_use_cases._build_stack_profile(item, entity_kind=entity_kind)  # type: ignore[attr-defined]


def _candidate_passes_fast_filter(
    vacancy: dict[str, object],
    specialist: dict[str, object],
    vacancy_profile: dict[str, list[str]],
    specialist_profile: dict[str, list[str]],
) -> bool:
    vacancy_primary = {value for value in (vacancy_profile.get("primary") or []) if value and not str(value).startswith("profile_")}
    specialist_primary = {value for value in (specialist_profile.get("primary") or []) if value and not str(value).startswith("profile_")}
    if vacancy_primary and specialist_primary:
        if vacancy_primary & specialist_primary:
            return True
        role_family = getattr(matching_use_cases, "_PRIMARY_ROLE_FAMILY", {})
        vacancy_families = {role_family.get(value) for value in vacancy_primary}
        specialist_families = {role_family.get(value) for value in specialist_primary}
        if (vacancy_families - {None}) & (specialist_families - {None}):
            return True

    vacancy_terms = {
        str(value).strip().lower()
        for value in _stack_values_for_filter(vacancy)
        if len(str(value).strip()) >= 3
    }
    if not vacancy_terms:
        return False
    specialist_text = " ".join(_stack_values_for_filter(specialist)).lower()
    return any(term in specialist_text for term in vacancy_terms)


def _select_matching_candidates(
    vacancy: dict[str, object],
    vector_hits: list[dict[str, object]],
    specialists: list[dict[str, object]],
) -> list[dict[str, object]]:
    vector_ids = {str(hit.get("id") or "") for hit in vector_hits}
    vacancy_profile = _profile_for_filter(vacancy, entity_kind="VACANCY")
    candidates: list[dict[str, object]] = []
    for specialist in specialists:
        specialist_id = str(specialist.get("id") or "")
        specialist_profile = specialist.get("_fast_match_profile")
        if not isinstance(specialist_profile, dict):
            specialist_profile = _profile_for_filter(specialist, entity_kind="BENCH")
            specialist["_fast_match_profile"] = specialist_profile
        if specialist_id in vector_ids or _candidate_passes_fast_filter(vacancy, specialist, vacancy_profile, specialist_profile):
            candidates.append(specialist)
    return _merge_hits_by_id(vector_hits, candidates)


def _prune_stale_matches(engine) -> int:
    ensure_own_specialists_registry_table(engine)
    own_url = get_effective_setting(
        engine,
        OWN_BENCH_SOURCE_URL_KEY,
        "OWN_BENCH_SOURCE_URL",
        OWN_BENCH_DEFAULT_URL,
    )
    visible_specialist_filter = matching_use_cases._visible_specialist_filter_sql("s")
    active_vacancy_filter = matching_use_cases._active_vacancy_filter_sql("v")
    query = text(
        f"""
        DELETE FROM matches m
        USING vacancies v, specialists s
        WHERE v.id = m.vacancy_id
          AND s.id = m.specialist_id
          AND (
            NOT ({active_vacancy_filter})
            OR NOT ({visible_specialist_filter})
          )
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query, {"own_url": own_url})
    return int(result.rowcount or 0)


def _dedupe_match_rows(engine) -> int:
    query = text(
        """
        DELETE FROM matches m
        USING (
          SELECT ctid
          FROM (
            SELECT
              ctid,
              ROW_NUMBER() OVER (
                PARTITION BY vacancy_id, specialist_id
                ORDER BY similarity_score DESC, updated_at DESC NULLS LAST, created_at DESC NULLS LAST
              ) AS rn
            FROM matches
          ) ranked
          WHERE ranked.rn > 1
        ) duplicates
        WHERE m.ctid = duplicates.ctid
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query)
    return int(result.rowcount or 0)


FULL_REFRESH_LIMIT = 5000
TELEGRAM_REFRESH_BACKFILL_LIMIT = 100
TELEGRAM_REFRESH_BACKFILL_TIMEOUT_SEC = 45
TELEGRAM_REFRESH_IMPORT_LIMIT = 120


def _is_archive_channel_title(title: object, username: object = "", source_kind: object = "") -> bool:
    haystack = " ".join(str(value or "") for value in (title, username, source_kind))
    repaired = _repair_text_value(haystack)
    normalized = f"{haystack} {repaired}".lower()
    return "архив" in normalized or "archive" in normalized


async def _backfill_telegram_sources_once(limit: int = 1000) -> dict[str, int]:
    settings = CollectorSettings.load()
    settings = replace(
        settings,
        backfill_enabled=True,
        backfill_limit=max(1, min(limit, TELEGRAM_REFRESH_BACKFILL_LIMIT)),
        backfill_days=max(int(settings.backfill_days or 0), 14),
    )
    collector = TelethonCollector(settings)
    saved_messages = 0
    channels_count = 0
    try:
        await ensure_schema(collector.engine)
        await collector.client.start()
        await collector._init_forwarder_if_needed()
        await collector._init_archive_if_needed()
        channels, _ = await collector._load_all_channel_dialogs()
        channels = [
            channel
            for channel in channels
            if not _is_archive_channel_title(channel.title, channel.username, channel.source_kind)
        ]
        channels_count = len(channels)
        for channel in channels:
            saved_messages += await collector._backfill_channel(channel)
    finally:
        await collector.close()
    return {"channels": channels_count, "saved_messages": saved_messages}


def _same_json_stack(left: object, right: object) -> bool:
    def _normalize(value: object) -> list[str]:
        raw_values = value if isinstance(value, list) else [value]
        out: list[str] = []
        for item in raw_values:
            text_value = str(item or "").strip()
            if text_value:
                out.append(text_value.casefold())
        return out

    return _normalize(left) == _normalize(right)


def _repair_saved_vacancy_for_matching(engine, vacancy: dict[str, object]) -> dict[str, object]:
    raw_text = str(vacancy.get("original_text") or "").strip()
    vacancy_id = str(vacancy.get("id") or "").strip()
    if not raw_text or not vacancy_id:
        return vacancy

    normalized = extraction_use_cases.normalize_vacancy_item(dict(vacancy), raw_text)
    next_values = {
        "role": normalized.get("role") if normalized.get("role") and normalized.get("role") != "Unknown" else vacancy.get("role"),
        "stack": normalized.get("stack") or vacancy.get("stack") or [],
        "grade": normalized.get("grade") or vacancy.get("grade"),
        "rate_min": normalized.get("rate_min"),
        "rate_max": normalized.get("rate_max"),
        "currency": normalized.get("currency") or vacancy.get("currency"),
        "company": normalized.get("company") or vacancy.get("company"),
        "location": normalized.get("location") or vacancy.get("location"),
    }

    changed = False
    for key, next_value in next_values.items():
        current_value = vacancy.get(key)
        if key == "stack":
            if not _same_json_stack(current_value, next_value):
                changed = True
                break
            continue
        if str(current_value or "").strip() != str(next_value or "").strip():
            changed = True
            break

    if not changed:
        return vacancy

    update_sql = text(
        """
        UPDATE vacancies
        SET role = CAST(:role AS text),
            stack = CAST(:stack AS jsonb),
            grade = CAST(:grade AS varchar),
            rate_min = :rate_min,
            rate_max = :rate_max,
            currency = CAST(:currency AS varchar),
            company = CAST(:company AS text),
            location = CAST(:location AS text),
            updated_at = NOW()
        WHERE id = CAST(:vacancy_id AS uuid)
        """
    )
    with engine.begin() as connection:
        connection.execute(
            update_sql,
            {
                "vacancy_id": vacancy_id,
                "role": next_values["role"],
                "stack": json.dumps(next_values["stack"], ensure_ascii=False),
                "grade": next_values["grade"],
                "rate_min": next_values["rate_min"],
                "rate_max": next_values["rate_max"],
                "currency": next_values["currency"],
                "company": next_values["company"],
                "location": next_values["location"],
            },
        )

    repaired = {**vacancy, **next_values}
    repaired["embedding_text"] = None
    return repaired


def _rebuild_matching_now(engine, *, limit: int = FULL_REFRESH_LIMIT) -> MatchingRebuildResponse:
    ensure_own_specialists_registry_table(engine)
    own_bench_url = get_effective_setting(
        engine,
        OWN_BENCH_SOURCE_URL_KEY,
        "OWN_BENCH_SOURCE_URL",
        OWN_BENCH_DEFAULT_URL,
    )
    specialists = matching_use_cases.list_active_specialists_for_matching(engine, own_bench_url=own_bench_url)
    processed_vacancies = 0
    updated_matches = 0
    skipped_empty_matches = 0
    effective_limit = FULL_REFRESH_LIMIT if limit <= 0 else max(1, min(limit, FULL_REFRESH_LIMIT))
    _dedupe_match_rows(engine)
    for vacancy in list_vacancies(engine, limit=effective_limit, offset=0):
        vacancy = _repair_saved_vacancy_for_matching(engine, vacancy)
        query_emb = vacancy.get("embedding_text")
        search_text = build_search_text(vacancy)
        query_embedding = _parse_embedding_text(query_emb) if query_emb else None
        vector_hits = matching_use_cases.search_specialists(
            engine,
            query_embedding,
            search_text,
            80,
            own_bench_url=own_bench_url,
            vector_dim=768,
            vector_str_fn=lambda values: "[" + ",".join(f"{float(v):.8f}" for v in values) + "]",
        )

        # Vector search is fast but can miss a valid person. The catalog/stack
        # prefilter keeps the safety net, but avoids comparing every vacancy with
        # every unrelated specialist on every full refresh.
        candidate_pool = _select_matching_candidates(vacancy, vector_hits, specialists)
        ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, candidate_pool)
        ranked_hits = [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
        if not ranked_hits:
            skipped_empty_matches += 1
            processed_vacancies += 1
            continue
        matching_use_cases.upsert_matches(engine, str(vacancy["id"]), ranked_hits)
        processed_vacancies += 1
        updated_matches += len(ranked_hits)
    _dedupe_match_rows(engine)

    write_audit_event(
        engine,
        event_type="matching.rebuild",
        entity_type="system",
        payload={
            "processed_vacancies": processed_vacancies,
            "updated_matches": updated_matches,
            "skipped_empty_matches": skipped_empty_matches,
            "limit": effective_limit,
        },
    )
    return MatchingRebuildResponse(status="ok", processed_vacancies=processed_vacancies, updated_matches=updated_matches)


def _rebuild_matching_background(limit: int = FULL_REFRESH_LIMIT) -> None:
    engine = get_engine()
    try:
        _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        write_audit_event(
            engine,
            event_type="matching.rebuild_background_failed",
            entity_type="system",
            payload={"limit": limit, "error": str(exc)},
        )


def _run_full_refresh_background(limit: int = FULL_REFRESH_LIMIT) -> None:
    engine = get_engine()
    errors: list[str] = []
    telegram_backfill_channels = 0
    telegram_backfill_saved_messages = 0
    telegram_selected_messages = 0
    telegram_imported_vacancies = 0
    closed_vacancies = 0
    stale_matches_removed = 0
    rebuild_result = MatchingRebuildResponse(status="skipped")

    try:
        backfill_result = _run_async_compatible(
            asyncio.wait_for(
                _backfill_telegram_sources_once(limit=TELEGRAM_REFRESH_BACKFILL_LIMIT),
                timeout=TELEGRAM_REFRESH_BACKFILL_TIMEOUT_SEC,
            )
        )
        telegram_backfill_channels = int(backfill_result.get("channels") or 0)
        telegram_backfill_saved_messages = int(backfill_result.get("saved_messages") or 0)
    except asyncio.TimeoutError:
        errors.append(f"telegram_backfill_timeout: Telegram did not respond within {TELEGRAM_REFRESH_BACKFILL_TIMEOUT_SEC}s")
    except Exception as exc:
        errors.append(f"telegram_backfill_failed: {exc}")

    try:
        telegram_result = import_telegram_vacancies(limit=TELEGRAM_REFRESH_IMPORT_LIMIT)
        telegram_selected_messages = int(telegram_result.selected_messages or 0)
        telegram_imported_vacancies = int(telegram_result.imported_vacancies or 0)
        errors.extend(telegram_result.errors[:20])
    except Exception as exc:
        errors.append(f"telegram_import_failed: {exc}")

    try:
        reconcile_result = reconcile_vacancy_statuses(limit=5000)
        closed_vacancies = int(reconcile_result.closed_vacancies or 0)
    except Exception as exc:
        errors.append(f"vacancy_reconcile_failed: {exc}")

    try:
        stale_matches_removed = _prune_stale_matches(engine)
        rebuild_result = _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        errors.append(f"matching_rebuild_failed: {exc}")

    write_audit_event(
        engine,
        event_type="project.full_refresh.background_finished",
        entity_type="system",
        payload={
            "telegram_selected_messages": telegram_selected_messages,
            "telegram_backfill_channels": telegram_backfill_channels,
            "telegram_backfill_saved_messages": telegram_backfill_saved_messages,
            "telegram_imported_vacancies": telegram_imported_vacancies,
            "closed_vacancies": closed_vacancies,
            "stale_matches_removed": stale_matches_removed,
            "processed_vacancies": rebuild_result.processed_vacancies,
            "updated_matches": rebuild_result.updated_matches,
            "errors": errors[:20],
        },
    )


@router.get("/overview", response_model=AdminOverviewResponse)
def get_admin_overview() -> AdminOverviewResponse:
    engine = get_engine()
    db_ok = ping_db()
    return AdminOverviewResponse(
        status="ok" if db_ok else "degraded",
        database="ok" if db_ok else "down",
        counts=_load_counts(engine),
        jobs=get_job_counts(engine),
        own_bench=get_sync_status(engine),
        activity=load_dashboard_activity(engine),
        recent_imports=list_recent_imports(engine, limit=10),
        recent_sources=list_recent_sources(engine, limit=10),
    )


@router.post("/jobs/own-bench-sync", response_model=ImportJobAcceptedResponse)
def run_own_bench_sync() -> ImportJobAcceptedResponse:
    engine = get_engine()
    source_url = get_effective_setting(
        engine,
        OWN_BENCH_SOURCE_URL_KEY,
        "OWN_BENCH_SOURCE_URL",
        OWN_BENCH_DEFAULT_URL,
    )
    if not source_url:
        raise HTTPException(status_code=400, detail="own_bench_source_url_not_configured")
    job = enqueue_own_bench_sync(engine, source_url=source_url, reason="manual_api")
    job = _execute_admin_job_inline(engine, job, event_prefix="own_bench_sync")
    write_audit_event(
        engine,
        event_type="own_bench_sync.manual_api",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url, "status": job.status, "error": job.error},
    )
    return ImportJobAcceptedResponse(job_id=job.id, status=job.status)


@router.post("/jobs/partner-sync", response_model=ImportJobAcceptedResponse)
def run_partner_sync() -> ImportJobAcceptedResponse:
    engine = get_engine()
    source_url = get_effective_setting(
        engine,
        PARTNER_COMPANIES_SOURCE_URL_KEY,
        "PARTNER_COMPANIES_SOURCE_URL",
        PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    )
    if not source_url:
        raise HTTPException(status_code=400, detail="partner_companies_source_url_not_configured")
    source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
    job = enqueue_partner_companies_sync(engine, source_url=source_url, source_urls=source_urls, reason="manual_api")
    job = _execute_admin_job_inline(engine, job, event_prefix="partner_sync")
    write_audit_event(
        engine,
        event_type="partner_sync.manual_api",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url, "source_urls_count": len(source_urls), "status": job.status, "error": job.error},
    )
    return ImportJobAcceptedResponse(job_id=job.id, status=job.status)


@router.get("/partner-bench-sources", response_model=PartnerBenchSourceListResponse)
def list_partner_bench_sources() -> PartnerBenchSourceListResponse:
    engine = get_engine()
    source_fetcher = get_source_fetcher()
    registry_url = get_effective_setting(
        engine,
        PARTNER_COMPANIES_SOURCE_URL_KEY,
        "PARTNER_COMPANIES_SOURCE_URL",
        PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    )
    if not registry_url:
        return PartnerBenchSourceListResponse(items=[])
    items = [
        PartnerBenchSourceItem(**entry)
        for entry in extract_partner_company_sources_from_sheet(registry_url, source_fetcher)
    ]
    return PartnerBenchSourceListResponse(items=items)


@router.post("/dev/seed-demo")
def seed_demo() -> dict[str, object]:
    engine = get_engine()
    result = seed_demo_data(engine, get_repo())
    write_audit_event(
        engine,
        event_type="dev.seed_demo",
        entity_type="system",
        payload=result,
    )
    return {"status": "ok", "seeded": result}


@router.get("/telegram/channels", response_model=TelegramChannelListResponse)
def list_telegram_channels() -> TelegramChannelListResponse:
    engine = get_engine()
    query = text(
        """
        SELECT telegram_id, title, username, COALESCE(source_kind, 'chat') AS source_kind,
               is_active, COALESCE(last_message_id, 0) AS last_message_id, added_at, updated_at
        FROM channels
        ORDER BY added_at ASC, telegram_id ASC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query).mappings().all()
    return TelegramChannelListResponse(items=[TelegramChannelItem(**dict(row)) for row in rows])


@router.post("/telegram/channels", response_model=TelegramChannelItem)
def upsert_telegram_channel(payload: TelegramChannelUpsertRequest) -> TelegramChannelItem:
    engine = get_engine()
    resolved_payload = _run_async_compatible(_resolve_telegram_channel_payload(payload))
    query = text(
        """
        INSERT INTO channels(telegram_id, title, username, source_kind, is_active, last_message_id)
        VALUES (:telegram_id, :title, :username, :source_kind, :is_active, 0)
        ON CONFLICT (telegram_id) DO UPDATE SET
          title = EXCLUDED.title,
          username = EXCLUDED.username,
          source_kind = EXCLUDED.source_kind,
          is_active = EXCLUDED.is_active,
          updated_at = NOW()
        RETURNING telegram_id, title, username, COALESCE(source_kind, 'chat') AS source_kind,
                  is_active, COALESCE(last_message_id, 0) AS last_message_id, added_at, updated_at
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query, resolved_payload).mappings().one()
    write_audit_event(
        engine,
        event_type="telegram.channel.upsert",
        entity_type="telegram_channel",
        entity_id=str(resolved_payload["telegram_id"]),
        payload=resolved_payload,
    )
    return TelegramChannelItem(**dict(row))


@router.post("/telegram/import-vacancies", response_model=TelegramImportResponse)
def import_telegram_vacancies(limit: int = 200) -> TelegramImportResponse:
    engine = get_engine()
    repo = get_repo()
    ollama = get_ollama_client()
    source_fetcher = get_source_fetcher()
    query = text(
        """
        SELECT
          raw.channel_id,
          raw.message_id,
          raw.chat_title,
          raw.sender_id,
          raw.sender_name,
          raw.message_date,
          raw.edited_at,
          raw.message_url,
          raw.raw_text,
          raw.raw_entities,
          raw.attachment_path,
          raw.attachment_type,
          ch.source_kind
        FROM tg_messages_raw raw
        JOIN channels ch ON ch.telegram_id = raw.channel_id
        WHERE ch.is_active = TRUE
          AND COALESCE(ch.source_kind, '') <> 'archive'
          AND LOWER(COALESCE(ch.title, '')) NOT LIKE '%archive%'
          AND LOWER(COALESCE(ch.title, '')) NOT LIKE '%архив%'
          AND NOT EXISTS (
            SELECT 1
            FROM sources s
            WHERE s.entity_type = 'vacancy'
              AND (
                (raw.message_url IS NOT NULL AND s.message_url = raw.message_url)
                OR (
                  raw.message_url IS NULL
                  AND s.channel_id = raw.channel_id
                  AND (s.source_meta ->> 'raw_message_id') = CAST(raw.message_id AS text)
                )
              )
          )
        ORDER BY raw.message_date DESC NULLS LAST, raw.created_at DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": max(1, min(limit, FULL_REFRESH_LIMIT))}).mappings().all()

    imported_vacancies = 0
    skipped = 0
    hidden = 0
    errors: list[str] = []
    entity_refs: list[ImportEntityRef] = []

    for row in rows:
        try:
            summary = import_use_cases.process_telegram_import(
                f"telegram_sync_{uuid.uuid4().hex[:12]}",
                engine=engine,
                repo=repo,
                ollama=ollama,
                source_fetcher=source_fetcher,
                payload={
                    "channel_id": row["channel_id"],
                    "message_id": row["message_id"],
                    "chat_title": row["chat_title"],
                    "sender_id": row["sender_id"],
                    "sender_name": row["sender_name"],
                    "message_date": row["message_date"],
                    "edited_at": row["edited_at"],
                    "message_url": row["message_url"],
                    "raw_text": row["raw_text"],
                    "raw_entities": row["raw_entities"],
                    "attachment_path": row["attachment_path"],
                    "attachment_mime_type": row["attachment_type"],
                    "source_kind": row["source_kind"],
                },
            )
        except Exception as exc:
            errors.append(f"telegram_message_import_failed:{row['message_url'] or row['message_id']}: {exc}")
            continue
        imported_vacancies += summary.vacancies
        skipped += summary.skipped
        hidden += summary.hidden
        errors.extend(summary.errors)
        entity_refs.extend(ImportEntityRef(**ref) for ref in summary.entity_refs if ref.get("entity_type") == "vacancy")

    write_audit_event(
        engine,
        event_type="telegram.vacancies.import_sync",
        entity_type="system",
        payload={
            "selected_messages": len(rows),
            "imported_vacancies": imported_vacancies,
            "skipped": skipped,
            "hidden": hidden,
            "errors": errors[:20],
        },
    )
    return TelegramImportResponse(
        status="ok",
        selected_messages=len(rows),
        imported_vacancies=imported_vacancies,
        skipped=skipped,
        hidden=hidden,
        errors=errors,
        entity_refs=entity_refs,
    )


@router.post("/matching/rebuild", response_model=MatchingRebuildResponse)
def rebuild_matching(limit: int = FULL_REFRESH_LIMIT) -> MatchingRebuildResponse:
    engine = get_engine()
    try:
        _prune_stale_matches(engine)
        return _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        write_audit_event(
            engine,
            event_type="matching.rebuild_failed",
            entity_type="system",
            payload={"limit": limit, "error": f"{type(exc).__name__}: {exc}"},
        )
        raise HTTPException(status_code=500, detail=f"matching_rebuild_failed: {type(exc).__name__}: {exc}") from exc


@router.post("/refresh/full", response_model=FullRefreshResponse)
def refresh_full(background_tasks: BackgroundTasks, limit: int = FULL_REFRESH_LIMIT) -> FullRefreshResponse:
    engine = get_engine()
    errors: list[str] = []
    own_bench_job_id: str | None = None
    partner_sync_job_id: str | None = None

    try:
        source_url = get_effective_setting(
            engine,
            OWN_BENCH_SOURCE_URL_KEY,
            "OWN_BENCH_SOURCE_URL",
            OWN_BENCH_DEFAULT_URL,
        )
        if source_url:
            own_bench_job = enqueue_own_bench_sync(engine, source_url=source_url, reason="full_refresh")
            own_bench_job = _execute_admin_job_inline(engine, own_bench_job, event_prefix="own_bench_sync")
            own_bench_job_id = own_bench_job.id
            if own_bench_job.status != "completed":
                errors.append(f"own_bench_sync_failed: {own_bench_job.error or own_bench_job.status}")
    except Exception as exc:
        errors.append(f"own_bench_sync_failed: {exc}")

    try:
        source_url = get_effective_setting(
            engine,
            PARTNER_COMPANIES_SOURCE_URL_KEY,
            "PARTNER_COMPANIES_SOURCE_URL",
            PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
        )
        source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
        if source_url:
            partner_sync_job = enqueue_partner_companies_sync(
                engine,
                source_url=source_url,
                source_urls=source_urls,
                reason="full_refresh",
            )
            partner_sync_job = _execute_admin_job_inline(engine, partner_sync_job, event_prefix="partner_sync")
            partner_sync_job_id = partner_sync_job.id
            if partner_sync_job.status != "completed":
                errors.append(f"partner_sync_failed: {partner_sync_job.error or partner_sync_job.status}")
    except Exception as exc:
        errors.append(f"partner_sync_failed: {exc}")

    background_tasks.add_task(_run_full_refresh_background, limit)

    write_audit_event(
        engine,
        event_type="project.full_refresh.enqueued",
        entity_type="system",
        payload={
            "own_bench_job_id": own_bench_job_id,
            "partner_sync_job_id": partner_sync_job_id,
            "errors": errors[:20],
        },
    )
    return FullRefreshResponse(
        status="ok" if not errors else "partial",
        matching_rebuild_started=True,
        own_bench_job_id=own_bench_job_id,
        partner_sync_job_id=partner_sync_job_id,
        errors=errors[:20],
    )


@router.post("/vacancies/reconcile-statuses", response_model=VacancyStatusReconcileResponse)
def reconcile_vacancy_statuses(limit: int = 2000) -> VacancyStatusReconcileResponse:
    engine = get_engine()
    query = text(
        """
        SELECT
          v.id,
          v.status,
          v.description,
          v.original_text,
          v.created_at,
          v.updated_at,
          v.expires_at,
          s.raw_text,
          s.source_url,
          s.published_at,
          s.source_meta,
          s.raw_entities
        FROM vacancies v
        LEFT JOIN LATERAL (
          SELECT
            s.raw_text,
            COALESCE(
              s.message_url,
              s.external_url,
              s.source_meta ->> 'source_url',
              s.source_meta ->> 'external_url'
            ) AS source_url,
            COALESCE(
              raw.message_date,
              NULLIF(s.source_meta ->> 'message_date', '')::timestamptz
            ) AS published_at,
            s.source_meta,
            COALESCE(raw.raw_entities, s.source_meta -> 'raw_entities') AS raw_entities
          FROM sources s
          LEFT JOIN tg_messages_raw raw
            ON raw.message_url = s.message_url
            OR (
              raw.channel_id = s.channel_id
              AND (s.source_meta ->> 'raw_message_id') = CAST(raw.message_id AS text)
            )
          WHERE s.entity_type = 'vacancy' AND s.entity_id = v.id
          ORDER BY s.created_at DESC
          LIMIT 1
        ) s ON TRUE
        WHERE v.status <> 'hidden'
        ORDER BY v.updated_at DESC
        LIMIT :limit
        """
    )
    processed_vacancies = 0
    closed_vacancies = 0
    deleted_vacancies = 0
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": max(1, min(limit, 5000))}).mappings().all()
        for row in rows:
            processed_vacancies += 1
            raw_text = row.get("raw_text") or row.get("original_text") or ""
            source_url = str(row.get("source_url") or "").strip()
            should_close = not bool(re.search(r"https?://", source_url, flags=re.IGNORECASE))
            close_reason = "invalid_vacancy:no_source_link" if should_close else ""
            if not should_close:
                should_close, close_reason = _looks_closed_vacancy(raw_text, row.get("source_meta"), row.get("raw_entities"))
            if not should_close:
                expired, expire_reason, resolved_expires_at = resolve_vacancy_expiration_action(
                    created_at=row.get("created_at"),
                    updated_at=row.get("updated_at"),
                    expires_at=row.get("expires_at"),
                    published_at=row.get("published_at"),
                    original_text=raw_text,
                    description=row.get("description"),
                )
                if resolved_expires_at is not None and row.get("expires_at") != resolved_expires_at:
                    connection.execute(
                        text(
                            """
                            UPDATE vacancies
                            SET expires_at = :expires_at
                            WHERE id = CAST(:vacancy_id AS uuid)
                            """
                        ),
                        {"vacancy_id": str(row["id"]), "expires_at": resolved_expires_at},
                    )
                if expired:
                    should_close = True
                    close_reason = expire_reason
            if not should_close:
                continue
            result = connection.execute(
                text(
                    """
                    DELETE FROM vacancies
                    WHERE id = CAST(:vacancy_id AS uuid)
                    """
                ),
                {"vacancy_id": str(row["id"])},
            )
            removed = max(0, int(result.rowcount or 0))
            deleted_vacancies += removed
            closed_vacancies += removed

    write_audit_event(
        engine,
        event_type="vacancies.reconcile_statuses",
        entity_type="system",
        payload={
            "processed_vacancies": processed_vacancies,
            "closed_vacancies": closed_vacancies,
            "deleted_vacancies": deleted_vacancies,
            "vacancy_ttl_business_days": VACANCY_TTL_BUSINESS_DAYS,
        },
    )
    return VacancyStatusReconcileResponse(
        status="ok",
        processed_vacancies=processed_vacancies,
        closed_vacancies=closed_vacancies,
        deleted_vacancies=deleted_vacancies,
    )


@router.post("/exports/save-csv", response_model=ExportSaveResponse)
def save_csv_export(payload: ExportSaveRequest) -> ExportSaveResponse:
    _EXPORTS_DIR.mkdir(parents=True, exist_ok=True)
    filename = _safe_export_filename(payload.filename)
    file_path = _EXPORTS_DIR / filename
    with file_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle, delimiter=";")
        if payload.columns:
            writer.writerow([str(value or "") for value in payload.columns])
        for row in payload.rows:
            writer.writerow([str(value or "") for value in row])
    return ExportSaveResponse(
        status="ok",
        filename=filename,
        path=str(file_path),
        rows=len(payload.rows),
    )
