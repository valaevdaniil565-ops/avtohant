from __future__ import annotations

import asyncio
import csv
<<<<<<< HEAD
import json
from pathlib import Path
import re
import uuid

from fastapi import APIRouter, HTTPException
import requests
from sqlalchemy import text
from telethon import TelegramClient

from app.config import get_settings as get_legacy_settings
from app.db.repo import build_search_text
from app.collectors.tg_collector.collector import _botapi_channel_id_from_telethon_entity_id
from app.collectors.tg_collector.settings import Settings as CollectorSettings
from app.services.app_settings import (
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    PARTNER_COMPANIES_SOURCE_URL_KEY,
    PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    get_effective_setting,
    get_json_list_setting,
    get_setting,
)
from app.services.partner_companies import extract_partner_company_sources_from_sheet
from app.services.audit_log import write_audit_event
from app.use_cases import imports as import_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases.dev_seed import seed_demo_data
from app.use_cases.jobs import enqueue_own_bench_sync, enqueue_partner_companies_sync, get_job_counts
from app.use_cases.entities import _repair_text_value, list_specialists, list_vacancies
=======
from dataclasses import replace
from datetime import datetime, timezone
from io import BytesIO
import json
import os
from pathlib import Path
import re
import sys
import time
import uuid

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
import requests
from sqlalchemy import text
from telethon import TelegramClient
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest

from app.config import get_settings as get_legacy_settings
from app.db.repo import build_search_text
from app.collectors.tg_collector.collector import ChannelRow, TelethonCollector, _botapi_channel_id_from_telethon_entity_id
from app.collectors.tg_collector.db import ensure_schema
from app.collectors.tg_collector.settings import Settings as CollectorSettings
from app.integrations.mcp_source_fetcher.url_router import classify_url
from app.services.app_settings import (
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    get_effective_partner_companies_source_url,
    get_effective_setting,
    get_json_list_setting,
    get_setting,
    OWN_BENCH_DEFAULT_URL,
)
from app.services.partner_companies import (
    BENCH_PARTNER_CANONICAL_NAME_SET,
    _normalize_company_name,
    extract_partner_company_sources_from_sheet,
    is_known_bench_partner_name,
    resolve_known_bench_partner_name_by_url,
)
from app.services.audit_log import write_audit_event
from app.services.auth import require_admin_user
from app.services.own_specialists import ensure_own_specialists_registry_table
from app.services.partner_registry_defaults import (
    DEFAULT_PARTNER_BENCH_SOURCE_URLS,
    DEFAULT_TELEGRAM_VACANCY_CHANNELS_FROM_REGISTRY,
    LEGACY_PARTNER_COMPANIES_REGISTRY_URLS,
    PARTNER_COMPANIES_REGISTRY_CURRENT_URL,
)
from app.services.vacancy_lifecycle import (
    VACANCY_SOURCE_LOOKBACK_DAYS,
    VACANCY_TTL_BUSINESS_DAYS,
    resolve_vacancy_expiration_action,
)
from app.utils.telegram_proxy import get_telegram_requests_proxies
from app.use_cases import imports as import_use_cases
from app.use_cases import extraction as extraction_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases.dashboard import load_dashboard_activity
from app.use_cases.dev_seed import seed_demo_data
from app.use_cases.jobs import (
    JobRecord,
    complete_job,
    enqueue_job,
    enqueue_own_bench_sync,
    enqueue_partner_companies_sync,
    execute_job,
    fail_job,
    get_job,
    get_job_counts,
)
from app.services.text_safety import repair_mojibake_text
from app.use_cases.entities import (
    _is_our_funnel_vacancy,
    hide_specialists_without_cv,
    hide_unmapped_vacancies,
    list_specialists,
    list_vacancies,
    promote_inbox_vacancies,
    reactivate_table_specialists,
)
>>>>>>> gitlab-backend/master
from app.use_cases.own_bench import get_sync_status
from app.use_cases.source_trace import list_recent_imports, list_recent_sources
from backend.app.api.schemas import (
    AdminOverviewResponse,
    ExportSaveRequest,
    ExportSaveResponse,
<<<<<<< HEAD
=======
    ExportXlsxRequest,
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
=======
    TestInboxVacancyResponse,
>>>>>>> gitlab-backend/master
)
from backend.app.api.deps import get_ollama_client, get_repo, get_source_fetcher
from backend.app.db.session import get_engine, ping_db

router = APIRouter()
<<<<<<< HEAD
_EXPORTS_DIR = Path("C:/elm/autohant/exports")

_TG_USERNAME_RE = re.compile(r"(?:https?://)?t\.me/(?P<username>[A-Za-z0-9_]{5,})/?", re.IGNORECASE)
=======
# audit/PRIORITY.md, К3 (backend) -- this used to be hardcoded to a Windows
# path (C:/elm/autohant/exports). On the Linux prod host that isn't an
# absolute path at all, so POST /admin/exports/save-csv silently wrote files
# under ./C:/elm/autohant/exports/ relative to the process's cwd instead of
# wherever the operator expected. EXPORTS_DIR env var lets ops point this at
# the right place; default is a normal Linux data directory.
_EXPORTS_DIR = Path(os.getenv("EXPORTS_DIR", "/var/lib/autohant/exports"))

_TG_USERNAME_RE = re.compile(r"(?:https?://)?t\.me/(?P<username>[A-Za-z0-9_]{5,})/?", re.IGNORECASE)
_TG_INVITE_RE = re.compile(r"(?:https?://)?t\.me/(?:joinchat/|\+)(?P<hash>[A-Za-z0-9_-]+)", re.IGNORECASE)
_BASE_TELEGRAM_VACANCY_CHANNELS = (
    {
        "channel_ref": "https://t.me/+W0099mGuEAs2NDUy",
        "telegram_id": -1001518770876,
        "title": "Holyweb | Запросы на аутстафф/аутсорс",
        "username": None,
    },
    {
        "channel_ref": "t.me/stratosfera_outstaff",
        "telegram_id": -1001254597341,
        "title": "IT Аутстафф запросы | Стратосфера",
        "username": "stratosfera_outstaff",
    },
    {
        "channel_ref": "t.me/matreshka_partners",
        "telegram_id": -1002186263117,
        "title": "Матрешка Partners IT Аутстафф",
        "username": "matreshka_partners",
    },
    {
        "channel_ref": "t.me/justprooftechit",
        "telegram_id": -1002324455727,
        "title": "IT вакансии от Prooftech IT",
        "username": "justprooftechit",
    },
    {
        "channel_ref": "https://t.me/IT_Test_Partners",
        "telegram_id": -1001803850016,
        "title": "IT Test || Partners",
        "username": "IT_Test_Partners",
    },
    {
        "channel_ref": "https://t.me/AGIMA_Outsource",
        "telegram_id": -1001294009783,
        "title": "AGIMA.Outsource",
        "username": "AGIMA_Outsource",
    },
    {
        "channel_ref": "https://t.me/SHEVEREV_OUTSTAFF",
        "telegram_id": -1002508587283,
        "title": "SHEVEREV | OUTSTAFF",
        "username": "SHEVEREV_OUTSTAFF",
    },
)
def _dedupe_default_telegram_channels(entries: list[dict[str, object]]) -> tuple[dict[str, object], ...]:
    seen: set[str] = set()
    out: list[dict[str, object]] = []
    for entry in entries:
        keys = {
            str(value or "").strip().lower()
            for value in (entry.get("telegram_id"), entry.get("username"), entry.get("channel_ref"))
            if str(value or "").strip()
        }
        if not keys or seen.intersection(keys):
            continue
        seen.update(keys)
        out.append({**entry, "source": "registry", "source_kind": "vacancy"})
    return tuple(out)


DEFAULT_TELEGRAM_VACANCY_CHANNELS = _dedupe_default_telegram_channels(
    [*_BASE_TELEGRAM_VACANCY_CHANNELS, *DEFAULT_TELEGRAM_VACANCY_CHANNELS_FROM_REGISTRY]
)


def _normalize_telegram_username_key(value: object) -> str:
    return _normalize_telegram_ref(str(value or "")).strip().lstrip("@").casefold()


def _default_vacancy_channel_ids() -> set[int]:
    return {
        int(channel["telegram_id"])
        for channel in DEFAULT_TELEGRAM_VACANCY_CHANNELS
        if channel.get("telegram_id")
    }


def _default_vacancy_channel_usernames() -> set[str]:
    return {
        username
        for channel in DEFAULT_TELEGRAM_VACANCY_CHANNELS
        for username in (_normalize_telegram_username_key(channel.get("username") or channel.get("channel_ref")),)
        if username and not username.startswith("+")
    }


def _is_default_vacancy_channel(value: object, username: object = "") -> bool:
    try:
        telegram_id = int(value)
    except (TypeError, ValueError):
        telegram_id = 0
    if telegram_id and telegram_id in _default_vacancy_channel_ids():
        return True
    username_key = _normalize_telegram_username_key(username)
    return bool(username_key and username_key in _default_vacancy_channel_usernames())


def _activate_known_vacancy_channels(engine) -> int:
    default_ids = sorted(_default_vacancy_channel_ids())
    default_usernames = sorted(_default_vacancy_channel_usernames())
    if not default_ids and not default_usernames:
        return 0

    conditions: list[str] = []
    params: dict[str, object] = {}
    if default_ids:
        conditions.append("telegram_id = ANY(:telegram_ids)")
        params["telegram_ids"] = default_ids
    if default_usernames:
        conditions.append("LOWER(TRIM(LEADING '@' FROM COALESCE(username, ''))) = ANY(:usernames)")
        params["usernames"] = default_usernames
    # Historical rows used "channel" for Telegram vacancy feeds. Keep them active
    # as vacancy sources so import does not depend on legacy source_kind values.
    conditions.append("COALESCE(source_kind, '') = 'channel'")

    query = text(
        f"""
        UPDATE channels
        SET source_kind = 'vacancy',
            is_active = TRUE,
            updated_at = NOW()
        WHERE {' OR '.join(conditions)}
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query, params)
    return int(result.rowcount or 0)
>>>>>>> gitlab-backend/master
_VACANCY_CLOSED_MARKERS = (
    "закрыт",
    "закрыта",
    "закрыто",
    "закрыты",
    "вакансия закрыта",
    "позиция закрыта",
<<<<<<< HEAD
=======
    "продолжаем поиск кандидатов",
>>>>>>> gitlab-backend/master
    "closed",
    "on hold",
    "на стопе",
    "неактуально",
    "в архиве",
)


<<<<<<< HEAD
def _normalize_vacancy_text(value: object) -> str:
    repaired = _repair_text_value(value)
=======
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
    "\u0438\u0442\u043e\u0433\u043e\u0432\u043e\u0435 \u0441\u0430\u043c\u043c\u0435\u0440\u0438",
    "\u0441\u0430\u043c\u043c\u0435\u0440\u0438 \u0432\u0441\u0442\u0440\u0435\u0447\u0438",
    "\u0447\u0435\u043a-\u043b\u0438\u0441\u0442 \u043f\u0440\u0430\u0432\u043e\u043a",
    "\u0441\u043b\u0435\u0434\u0443\u044e\u0449\u0430\u044f \u0432\u0441\u0442\u0440\u0435\u0447\u0430",
    "\u043a\u0430\u043a \u0431\u0443\u0434\u0435\u0442 \u0440\u0430\u0441\u0441\u0447\u0438\u0442\u044b\u0432\u0430\u0442\u044c\u0441\u044f",
    "\u0434\u0432\u0443\u0445\u0444\u0430\u0437\u043d\u044b\u0439 \u0430\u043b\u0433\u043e\u0440\u0438\u0442\u043c",
    "\u0442\u043e\u043f \u0441\u043e\u0432\u043f\u0430\u0434\u0435\u043d\u0438\u0439",
)


def _run_async_compatible(coro):
    if sys.platform.startswith("win") and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    return asyncio.run(coro)


def _full_refresh_inline_bench_sync_enabled() -> bool:
    return os.getenv("FULL_REFRESH_INLINE_BENCH_SYNC", "false").strip().lower() in {"1", "true", "yes", "on"}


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
    repaired = repair_mojibake_text(value)
>>>>>>> gitlab-backend/master
    base = repaired or str(value or "").strip()
    return base.lower()


<<<<<<< HEAD
def _looks_closed_vacancy(raw_text: object, source_meta: object) -> tuple[bool, str]:
    normalized = _normalize_vacancy_text(raw_text)
    if any(marker in normalized for marker in _VACANCY_CLOSED_MARKERS):
        return True, "text_marker"

=======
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


def _looks_closed_vacancy(
    raw_text: object,
    source_meta: object,
    raw_entities: object = None,
    *,
    role: object = None,
    description: object = None,
) -> tuple[bool, str]:
    struck_closed, struck_reason = _looks_closed_by_strikethrough(raw_text, raw_entities)
    if struck_closed:
        return True, struck_reason

    normalized = _normalize_vacancy_text(raw_text)
    if any(marker in normalized for marker in _VACANCY_NOISE_MARKERS):
        return True, "invalid_vacancy:noise"
    if any(marker in normalized for marker in _VACANCY_CLOSED_MARKERS):
        return True, "text_marker"

    fields = {"role": role, "description": description}
    raw_text_value = str(raw_text or "")
    role_value = str(role or "")
    if extraction_use_cases.looks_like_vacancy_noise(fields, raw_text_value, role=role_value):
        return True, "invalid_vacancy:noise"
    if not extraction_use_cases.has_vacancy_signal(fields, raw_text_value, role=role_value):
        return True, "invalid_vacancy:no_vacancy_signal"

>>>>>>> gitlab-backend/master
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


<<<<<<< HEAD
=======
def _extract_telegram_invite_hash(value: str | None) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    match = _TG_INVITE_RE.search(raw)
    return str(match.group("hash") or "").strip() if match else ""


def _resolve_public_telegram_channel_with_bot_api(
    username: str,
    *,
    title: str = "",
    source_kind: str = "chat",
    is_active: bool = True,
) -> dict[str, object] | None:
    username = _normalize_telegram_ref(username)
    if not username:
        return None
    bot_token = str(get_legacy_settings().BOT_TOKEN or "").strip()
    if not bot_token:
        return None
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
    if not isinstance(result, dict) or not result.get("id"):
        return None
    resolved_telegram_id = int(result["id"])
    resolved_title = title or str(result.get("title") or result.get("username") or username or resolved_telegram_id).strip()
    resolved_username = str(result.get("username") or username or "").strip() or None
    return {
        "telegram_id": resolved_telegram_id,
        "title": resolved_title,
        "username": resolved_username,
        "source_kind": source_kind,
        "is_active": is_active,
    }


>>>>>>> gitlab-backend/master
def _safe_export_filename(value: str) -> str:
    raw = str(value or "").strip() or "export.csv"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw)
    if not safe.lower().endswith(".csv"):
        safe = f"{safe}.csv"
    return safe


async def _resolve_telegram_channel_payload(payload: TelegramChannelUpsertRequest) -> dict[str, object]:
    telegram_id = payload.telegram_id
<<<<<<< HEAD
    username = _normalize_telegram_ref(payload.username or payload.channel_ref)
=======
    raw_ref = str(payload.username or payload.channel_ref or "").strip()
    invite_hash = _extract_telegram_invite_hash(raw_ref)
    username = "" if invite_hash else _normalize_telegram_ref(raw_ref)
>>>>>>> gitlab-backend/master
    resolved_title = str(payload.title or "").strip()

    if telegram_id is not None and resolved_title:
        return {
            "telegram_id": telegram_id,
            "title": resolved_title,
            "username": username or None,
            "source_kind": payload.source_kind,
            "is_active": payload.is_active,
        }

<<<<<<< HEAD
    if telegram_id is None and not username:
        raise HTTPException(status_code=400, detail="telegram_id_or_username_required")

=======
    if telegram_id is None and not username and not invite_hash:
        raise HTTPException(status_code=400, detail="telegram_id_or_username_required")

    entity = None
    if entity is None and username:
        bot_resolved = _resolve_public_telegram_channel_with_bot_api(
            username,
            title=resolved_title,
            source_kind=payload.source_kind,
            is_active=payload.is_active,
        )
        if bot_resolved is not None:
            return bot_resolved

>>>>>>> gitlab-backend/master
    settings = CollectorSettings.load()
    client = TelegramClient(settings.tg_session_name, settings.tg_api_id, settings.tg_api_hash)
    await client.connect()
    try:
<<<<<<< HEAD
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
=======
        if invite_hash:
            invite_result = await client(ImportChatInviteRequest(invite_hash))
            chats = list(getattr(invite_result, "chats", None) or [])
            entity = chats[0] if chats else None
        else:
            entity = await client.get_entity(username or telegram_id)
    except Exception:
        if invite_hash:
            try:
                entity = await client.get_entity(raw_ref)
            except Exception:
                entity = None
        else:
            entity = None
    finally:
        await client.disconnect()

    if entity is None and invite_hash:
        raise HTTPException(status_code=400, detail="telegram_invite_resolve_failed")

    if entity is None and username:
        bot_resolved = _resolve_public_telegram_channel_with_bot_api(
            username,
            title=resolved_title,
            source_kind=payload.source_kind,
            is_active=payload.is_active,
        )
        if bot_resolved is not None:
            return bot_resolved
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
    query = text(
        """
        SELECT
          (SELECT COUNT(*) FROM vacancies) AS vacancies,
          (SELECT COUNT(*) FROM specialists) AS specialists,
          (SELECT COUNT(*) FROM matches) AS matches,
=======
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
>>>>>>> gitlab-backend/master
          (SELECT COUNT(*) FROM sources) AS sources
        """
    )
    with engine.begin() as connection:
<<<<<<< HEAD
        row = connection.execute(query).mappings().first()
=======
        row = connection.execute(query, {"own_url": own_url}).mappings().first()
>>>>>>> gitlab-backend/master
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


<<<<<<< HEAD
def _prune_stale_matches(engine) -> int:
    query = text(
        """
        DELETE FROM matches m
        USING vacancies v, specialists s
        WHERE m.vacancy_id = v.id
          AND m.specialist_id = s.id
          AND (
            v.status <> 'active'
            OR s.status <> 'active'
            OR (v.expires_at IS NOT NULL AND v.expires_at <= NOW())
            OR COALESCE(
              (
                SELECT COALESCE(
                  raw.message_date,
                  NULLIF(src.source_meta ->> 'message_date', '')::timestamptz
                )
                FROM sources src
                LEFT JOIN tg_messages_raw raw ON raw.message_url = src.message_url
                WHERE src.entity_type = 'vacancy' AND src.entity_id = v.id
                ORDER BY COALESCE(
                  raw.message_date,
                  NULLIF(src.source_meta ->> 'message_date', '')::timestamptz
                ) DESC NULLS LAST,
                src.created_at DESC
                LIMIT 1
              ),
              v.created_at,
              v.updated_at
            ) < NOW() - INTERVAL '14 days'
          )
=======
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


def _list_specialists_for_rebuild_mapping(engine, *, own_bench_url: str | None = None) -> list[dict[str, object]]:
    own_url = (own_bench_url or "").strip()
    own_bench_condition = matching_use_cases._own_bench_specialist_condition_sql(include_own_url=True)
    sql = text(
        f"""
        SELECT
          s.id,
          s.role,
          s.stack::text AS stack,
          s.grade,
          s.rate_min,
          s.rate_max,
          s.currency,
          s.location,
          s.description,
          s.original_text,
          s.is_internal,
          0.0 AS sim,
          (
            SELECT COALESCE(src.external_url, src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {matching_use_cases._specialist_source_order_sql("src")}
            LIMIT 1
          ) AS url,
          (
            SELECT COALESCE(src.source_meta ->> 'source_display', src.message_url)
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {matching_use_cases._specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_display,
          (
            SELECT src.source_meta::text
            FROM sources src
            WHERE src.entity_type='specialist' AND src.entity_id=s.id
            {matching_use_cases._specialist_source_order_sql("src")}
            LIMIT 1
          ) AS source_meta,
          {own_bench_condition} AS is_own_bench_source
        FROM specialists s
        WHERE COALESCE(s.status, 'active') <> 'hidden'
          AND {matching_use_cases._specialist_has_cv_sql("s")}
        ORDER BY {matching_use_cases._own_bench_first_order_sql(own_bench_condition)}, s.updated_at DESC
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(sql, {"own_url": own_url}).mappings().all()
    return matching_use_cases.prefer_own_bench_hits(
        [matching_use_cases._hydrate_match_entity(dict(row), entity_type="specialist") for row in rows]
    )


def _append_best_specialist_coverage_matches(
    *,
    vacancies: list[dict[str, object]],
    specialists: list[dict[str, object]],
    match_rows: list[dict[str, object]],
) -> int:
    """Guarantee every visible specialist has at least one stored match when possible."""
    matched_specialist_ids = {str(row.get("specialist_id") or "") for row in match_rows}
    matched_pairs = {
        (str(row.get("vacancy_id") or ""), str(row.get("specialist_id") or ""))
        for row in match_rows
    }
    appended = 0
    for specialist in specialists:
        specialist_id = str(specialist.get("id") or "")
        if not specialist_id or specialist_id in matched_specialist_ids:
            continue
        # Coverage pass is intentionally softer than top-match ranking: the UI
        # needs every visible specialist to participate when there is at least
        # one business-compatible active vacancy.
        ranked_vacancies = matching_use_cases.rank_vacancy_hits(specialist, [dict(vacancy) for vacancy in vacancies])
        if not ranked_vacancies:
            continue
        best_vacancy = ranked_vacancies[0]
        vacancy_id = str(best_vacancy.get("id") or "")
        pair = (vacancy_id, specialist_id)
        if not vacancy_id or pair in matched_pairs:
            continue
        match_rows.append(
            {
                "vacancy_id": vacancy_id,
                "specialist_id": specialist_id,
                "score": float(best_vacancy.get("sim") or 0.0),
                "rank": 9000 + appended,
            }
        )
        matched_pairs.add(pair)
        matched_specialist_ids.add(specialist_id)
        appended += 1
    return appended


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
>>>>>>> gitlab-backend/master
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query)
    return int(result.rowcount or 0)


<<<<<<< HEAD
def _rebuild_matching_now(engine, *, limit: int = 200) -> MatchingRebuildResponse:
    specialists = list_specialists(engine, limit=5000, offset=0, bench_scope="all")
    own_bench_url = str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
    processed_vacancies = 0
    updated_matches = 0
    for vacancy in list_vacancies(engine, limit=max(1, min(limit, 5000)), offset=0):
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

        # Vector search is fast but can miss a valid person. The full active-bench
        # pass below is the safety net before we write matches to the database.
        candidate_pool = _merge_hits_by_id(vector_hits, specialists)
        ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, candidate_pool)
        ranked_hits = [hit for hit in ranked_hits if float(hit.get("sim") or 0.0) >= matching_use_cases.MATCH_THRESHOLD]
        matching_use_cases.upsert_matches(engine, str(vacancy["id"]), ranked_hits[:20])
        processed_vacancies += 1
        updated_matches += len(ranked_hits[:20])
=======
FULL_REFRESH_LIMIT = 20000
TELEGRAM_REFRESH_IMPORT_LIMIT = 20000
FULL_REFRESH_IMPORT_LIMIT = 20000
TELEGRAM_IMPORT_BATCH_SIZE = 250
TELEGRAM_VACANCY_LOAD_BACKFILL_LIMIT = 2000
TELEGRAM_VACANCY_LOAD_BACKFILL_DAYS = VACANCY_SOURCE_LOOKBACK_DAYS
TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC = 1800
TELEGRAM_REFRESH_BACKFILL_LIMIT = TELEGRAM_VACANCY_LOAD_BACKFILL_LIMIT
TELEGRAM_REFRESH_BACKFILL_TIMEOUT_SEC = TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC


TELEGRAM_COLLECTOR_STALE_DAYS = 2


def _append_backfill_errors(errors: list[str], backfill_result: dict[str, object]) -> None:
    for error in list(backfill_result.get("errors") or [])[:20]:
        errors.append(f"telegram_backfill_channel_failed: {error}")


def _newest_telegram_message_age_days(engine) -> float | None:
    try:
        with engine.begin() as connection:
            newest = connection.execute(text("SELECT MAX(message_date) FROM tg_messages_raw")).scalar()
    except Exception:
        return None
    if not isinstance(newest, datetime):
        return None
    if newest.tzinfo is None:
        newest = newest.replace(tzinfo=timezone.utc)
    return max((datetime.now(timezone.utc) - newest).total_seconds() / 86400.0, 0.0)


def _telegram_collector_stale_error(age_days: float | None) -> str | None:
    """Пустой импорт из-за молчащего коллектора — это не проблема разбора вакансий."""
    if age_days is None or age_days <= TELEGRAM_COLLECTOR_STALE_DAYS:
        return None
    return (
        f"telegram_collector_stale: the newest stored Telegram message is {age_days:.1f} days old, "
        "so there was nothing fresh to import. Check the collector service, its Telegram session "
        "and network access to Telegram."
    )


def _append_refresh_sanity_warnings(
    errors: list[str],
    *,
    reset_vacancies: bool,
    telegram_backfill_channels: int,
    telegram_backfill_saved_messages: int,
    telegram_selected_messages: int,
    telegram_imported_vacancies: int,
    newest_message_age_days: float | None = None,
) -> None:
    if not reset_vacancies:
        return
    if telegram_imported_vacancies <= 0:
        stale_error = _telegram_collector_stale_error(newest_message_age_days)
        if stale_error:
            errors.append(stale_error)
            return
    imported_anything = telegram_selected_messages > 0 or telegram_imported_vacancies > 0
    if telegram_backfill_channels <= 0:
        if imported_anything:
            # Сессия Telegram могла быть занята коллектором: вакансии всё равно
            # разобраны из уже собранных сообщений, это предупреждение, не сбой.
            errors.append(
                "telegram_backfill_channels_unreachable: Telegram backfill processed no channels; "
                f"vacancies were imported from stored messages (selected={telegram_selected_messages}, "
                f"imported={telegram_imported_vacancies})"
            )
        else:
            errors.append(
                "telegram_backfill_no_channels: no Telegram vacancy channels were processed "
                f"(saved={telegram_backfill_saved_messages}, selected={telegram_selected_messages}, "
                f"imported={telegram_imported_vacancies})"
            )
        return
    if telegram_backfill_saved_messages <= 0 and telegram_selected_messages <= 0:
        errors.append("telegram_backfill_no_messages: Telegram channels were processed, but no messages were available for import")
        return
    if telegram_selected_messages > 0 and telegram_imported_vacancies <= 0:
        errors.append("telegram_import_no_vacancies: Telegram messages were read, but no active vacancies were imported")


def _run_complete_telegram_backfill(*, force_from_latest: bool) -> dict[str, object]:
    return _run_async_compatible(
        asyncio.wait_for(
            _backfill_telegram_sources_once(
                limit=TELEGRAM_VACANCY_LOAD_BACKFILL_LIMIT,
                force_from_latest=force_from_latest,
                backfill_days=TELEGRAM_VACANCY_LOAD_BACKFILL_DAYS,
                limit_cap=TELEGRAM_VACANCY_LOAD_BACKFILL_LIMIT,
            ),
            timeout=TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC,
        )
    )


def _telegram_vacancy_load_blocker(
    result: dict[str, object],
    *,
    newest_message_age_days: float | None = None,
) -> str | None:
    """A manual vacancy load is only useful when Telegram was actually read.

    Soft channel-resolve failures (invite links / session DB locked) must not
    fail the whole job when messages were still imported from reachable channels.
    """
    errors = [str(error) for error in (result.get("errors") or []) if str(error).strip()]
    soft_markers = (
        "telegram_default_channel_failed:",
        "telegram_known_vacancy_channels_activate_failed:",
        "database is locked",
        "Connection to Telegram failed",
        "telegram_invite_resolve_failed",
        "telegram_channel_resolve_failed",
        # Недоступность Telegram при backfill не решает исход: ниже это проверяется
        # по фактическим метрикам импорта.
        "telegram_backfill_channels_unreachable",
        "telegram_backfill_channel_failed:",
        "telegram_backfill_timeout:",
        "telegram_backfill_failed:",
        # Сообщения прочитаны, но новых активных вакансий нет — это предупреждение, не сбой refresh.
        "telegram_import_no_vacancies",
        # Отдельные посты: Google Forms / чужие домены и пропавшие вложения
        # не отменяют успешный импорт остальных вакансий.
        "URL blocked by allowlist/security",
        "attachment missing",
        "No such file or directory",
        "telegram_message_import_failed:",
        "Empty telegram payload",
    )
    hard_errors = [
        error
        for error in errors
        if not any(marker.lower() in error.lower() for marker in soft_markers)
    ]
    if hard_errors:
        return "; ".join(hard_errors[:5])

    configured = int(result.get("default_channels_configured") or 0)
    processed_channels = int(result.get("telegram_backfill_channels") or 0)
    saved_messages = int(result.get("telegram_backfill_saved_messages") or 0)
    selected_messages = int(result.get("selected_messages") or 0)
    imported_vacancies = int(result.get("imported_vacancies") or 0)

    if configured <= 0:
        return "telegram_default_channels_empty: no Telegram vacancy channels are configured"
    if imported_vacancies <= 0:
        stale_error = _telegram_collector_stale_error(newest_message_age_days)
        if stale_error:
            return stale_error
    if processed_channels <= 0 and selected_messages <= 0 and imported_vacancies <= 0:
        return (
            "telegram_backfill_no_channels: Telegram collector did not process any vacancy channel "
            f"(saved={saved_messages}, selected={selected_messages}, imported={imported_vacancies}). "
            "Check server TG_API_ID/TG_API_HASH/TG_SESSION and channel access."
        )
    if saved_messages <= 0 and selected_messages <= 0 and imported_vacancies <= 0:
        return (
            "telegram_backfill_no_messages: Telegram channels were reachable, but no messages were saved. "
            "Check the server Telegram session, channel permissions and collector logs."
        )
    if selected_messages <= 0 and imported_vacancies <= 0:
        return (
            "telegram_import_no_selected_messages: messages were saved, but none were selected for vacancy import. "
            "Check tg_messages_raw/source_kind filters."
        )
    return None


def _safe_count_table(engine, table: str, where_sql: str = "") -> int:
    allowed_tables = {"matches", "sources", "tg_messages_raw", "vacancies"}
    if table not in allowed_tables:
        raise ValueError(f"unsupported table for count: {table}")
    query = f"SELECT COUNT(*) FROM {table} {where_sql}".strip()
    try:
        with engine.begin() as connection:
            return int(connection.execute(text(query)).scalar() or 0)
    except Exception:
        return 0


def _reset_vacancies_from_raw_messages(engine) -> dict[str, int | bool]:
    raw_messages = _safe_count_table(engine, "tg_messages_raw")
    if raw_messages <= 0:
        return {
            "done": False,
            "skipped": True,
            "tg_raw_messages": 0,
            "reset_vacancies": 0,
            "reset_vacancy_sources": 0,
            "reset_matches": 0,
        }

    before_vacancies = _safe_count_table(engine, "vacancies")
    before_vacancy_sources = _safe_count_table(engine, "sources", "WHERE entity_type = 'vacancy'")
    before_matches = _safe_count_table(engine, "matches")
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM matches"))
        connection.execute(text("DELETE FROM sources WHERE entity_type = 'vacancy'"))
        connection.execute(text("DELETE FROM vacancies"))
    return {
        "done": True,
        "skipped": False,
        "tg_raw_messages": raw_messages,
        "reset_vacancies": before_vacancies,
        "reset_vacancy_sources": before_vacancy_sources,
        "reset_matches": before_matches,
    }


def _skip_destructive_vacancy_reset(engine, *, reason: str) -> dict[str, object]:
    """Deprecated no-op standing in for the old destructive vacancy wipe.

    Keeps current vacancies visible while refresh rebuilds data from raw
    Telegram messages instead of deleting them first. The `reset_vacancies`
    flag on /admin/refresh/full is kept only for API back-compat (it still
    affects Telegram backfill depth and import limits) -- this function is
    what makes sure it no longer actually resets/deletes anything
    (audit/PRIORITY.md, К3). See _reset_vacancies_from_raw_messages above for
    what the real destructive version used to (and technically still could)
    do, if that behavior is ever intentionally restored.
    """
    return {
        "done": False,
        "skipped": True,
        "tg_raw_messages": _safe_count_table(engine, "tg_messages_raw"),
        "reset_vacancies": 0,
        "reset_vacancy_sources": 0,
        "reset_matches": 0,
        "reason": reason,
    }


def _promote_inbox_vacancies_safe(engine, errors: list[str], *, older_than=None) -> int:
    try:
        return int(promote_inbox_vacancies(engine, older_than=older_than).get("promoted") or 0)
    except Exception as exc:
        errors.append(f"inbox_promote_failed: {exc}")
        return 0


def _is_archive_channel_title(title: object, username: object = "", source_kind: object = "") -> bool:
    haystack = " ".join(str(value or "") for value in (title, username, source_kind))
    repaired = repair_mojibake_text(haystack)
    normalized = f"{haystack} {repaired}".lower()
    return "архив" in normalized or "archive" in normalized


async def _resolve_default_channel_entity(collector: TelethonCollector, channel_config: dict[str, object]) -> object:
    channel_ref = str(channel_config.get("channel_ref") or "").strip()
    invite_hash = _extract_telegram_invite_hash(channel_ref)
    if invite_hash:
        checked = await collector.client(CheckChatInviteRequest(invite_hash))
        entity = getattr(checked, "chat", None)
        if entity is not None:
            return entity
        imported = await collector.client(ImportChatInviteRequest(invite_hash))
        chats = list(getattr(imported, "chats", None) or [])
        if chats:
            return chats[0]

    username = str(channel_config.get("username") or "").strip()
    if username:
        return await collector.client.get_entity(username)
    return await collector.client.get_entity(int(channel_config["telegram_id"]))


async def _connect_collector_with_retry(collector, *, attempts: int = 3) -> None:
    """Сессия Telethon — файл SQLite, живой коллектор может держать её заблокированной."""
    last_error: Exception | None = None
    for attempt in range(1, max(1, attempts) + 1):
        try:
            await collector._connect_authorized_client(wait=False)
            return
        except Exception as exc:
            last_error = exc
            if "locked" not in str(exc).lower():
                raise
            await asyncio.sleep(0.6 * attempt)
    raise RuntimeError(f"telegram_session_busy: {last_error}")


async def _backfill_telegram_sources_once(
    limit: int = 1000,
    *,
    force_from_latest: bool = False,
    backfill_days: int | None = None,
    limit_cap: int = TELEGRAM_REFRESH_BACKFILL_LIMIT,
) -> dict[str, object]:
    settings = CollectorSettings.load()
    effective_backfill_days = max(
        int(settings.backfill_days or 0),
        int(backfill_days or VACANCY_SOURCE_LOOKBACK_DAYS),
        VACANCY_SOURCE_LOOKBACK_DAYS,
    )
    settings = replace(
        settings,
        backfill_enabled=True,
        backfill_limit=max(1, min(limit, max(1, int(limit_cap)))),
        backfill_days=effective_backfill_days,
    )
    collector = TelethonCollector(settings)
    saved_messages = 0
    channels_count = 0
    errors: list[str] = []
    try:
        await ensure_schema(collector.engine)
        await _connect_collector_with_retry(collector)
        await collector._init_forwarder_if_needed()
        await collector._init_archive_if_needed()
        channels, _ = await collector._load_all_channel_dialogs()
        default_channel_ids = {
            int(config["telegram_id"])
            for config in DEFAULT_TELEGRAM_VACANCY_CHANNELS
            if config.get("telegram_id")
        }
        channels_by_id = {channel.telegram_id: channel for channel in channels}
        extra_channels = [
            channel
            for channel in channels
            if channel.telegram_id not in default_channel_ids
            and not _is_archive_channel_title(channel.title, channel.username, channel.source_kind)
        ]

        for channel_config in DEFAULT_TELEGRAM_VACANCY_CHANNELS:
            try:
                entity = await _resolve_default_channel_entity(collector, channel_config)
                configured_id = channel_config.get("telegram_id")
                resolved_id = getattr(entity, "id", None)
                telegram_id = int(configured_id) if configured_id else _botapi_channel_id_from_telethon_entity_id(int(resolved_id))
                existing_channel = channels_by_id.get(telegram_id)
                channel = ChannelRow(
                    telegram_id=telegram_id,
                    title=(
                        str(channel_config.get("title") or channel_config.get("username") or telegram_id)
                        if existing_channel is None
                        else existing_channel.title
                    ),
                    username=(
                        str(channel_config.get("username") or "").strip()
                        or (existing_channel.username if existing_channel else None)
                    ),
                    last_message_id=(existing_channel.last_message_id if existing_channel else 0),
                    source_kind="vacancy",
                )
                saved_messages += int(
                    await collector._backfill_channel(
                        channel,
                        force_from_latest=force_from_latest,
                        entity_override=entity,
                    ) or 0
                )
                channels_count += 1
            except Exception as exc:
                errors.append(f"{channel_config.get('channel_ref')}: {type(exc).__name__}: {exc}")

        for channel in extra_channels:
            saved_messages += int(await collector._backfill_channel(channel, force_from_latest=force_from_latest) or 0)
            channels_count += 1
    finally:
        await collector.close()
    return {"channels": channels_count, "saved_messages": saved_messages, "errors": errors}


async def _ensure_default_telegram_vacancy_channels(engine) -> dict[str, object]:
    query = text(
        """
        INSERT INTO channels(telegram_id, title, username, source_kind, is_active, last_message_id)
        VALUES (:telegram_id, :title, :username, :source_kind, :is_active, 0)
        ON CONFLICT (telegram_id) DO UPDATE SET
          title = EXCLUDED.title,
          username = COALESCE(EXCLUDED.username, channels.username),
          source_kind = EXCLUDED.source_kind,
          is_active = TRUE,
          updated_at = NOW()
        """
    )
    ensured = 0
    errors: list[str] = []
    existing_by_username: dict[str, int] = {}
    existing_ids: set[int] = set()
    try:
        with engine.begin() as connection:
            rows = connection.execute(
                text("SELECT telegram_id, username, title FROM channels")
            ).mappings().all()
        for row in rows:
            telegram_id = int(row["telegram_id"] or 0)
            if telegram_id:
                existing_ids.add(telegram_id)
            username_key = _normalize_telegram_username_key(row.get("username") or "")
            if username_key:
                existing_by_username[username_key] = telegram_id
    except Exception as exc:
        errors.append(f"telegram_channels_lookup_failed: {exc}")

    client: TelegramClient | None = None
    settings = CollectorSettings.load()

    async def _connect_client() -> TelegramClient:
        nonlocal client
        if client is not None and client.is_connected():
            return client
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                pass
        last_error: Exception | None = None
        for attempt in range(1, 4):
            try:
                next_client = TelegramClient(settings.tg_session_name, settings.tg_api_id, settings.tg_api_hash)
                await next_client.connect()
                client = next_client
                return client
            except Exception as exc:
                last_error = exc
                message = str(exc).lower()
                if "database is locked" in message or "locked" in message:
                    await asyncio.sleep(0.4 * attempt)
                    continue
                raise
        raise RuntimeError(f"telegram_session_connect_failed: {last_error}")

    try:
        for channel_config in DEFAULT_TELEGRAM_VACANCY_CHANNELS:
            channel_ref = str(channel_config.get("channel_ref") or "")
            try:
                if channel_config.get("telegram_id"):
                    payload = {
                        "telegram_id": int(channel_config["telegram_id"]),
                        "title": str(channel_config.get("title") or channel_config.get("username") or channel_ref),
                        "username": channel_config.get("username"),
                        "source_kind": "vacancy",
                        "is_active": True,
                    }
                else:
                    username_key = _normalize_telegram_username_key(
                        channel_config.get("username") or channel_ref
                    )
                    cached_id = existing_by_username.get(username_key or "")
                    if cached_id:
                        payload = {
                            "telegram_id": cached_id,
                            "title": str(channel_config.get("title") or channel_config.get("username") or channel_ref),
                            "username": channel_config.get("username"),
                            "source_kind": "vacancy",
                            "is_active": True,
                        }
                    else:
                        invite_hash = _extract_telegram_invite_hash(channel_ref)
                        connected = await _connect_client()
                        entity = None
                        last_resolve_error: Exception | None = None
                        for attempt in range(1, 4):
                            try:
                                if invite_hash:
                                    checked = await connected(CheckChatInviteRequest(invite_hash))
                                    entity = getattr(checked, "chat", None)
                                    if entity is None:
                                        imported = await connected(ImportChatInviteRequest(invite_hash))
                                        chats = list(getattr(imported, "chats", None) or [])
                                        entity = chats[0] if chats else None
                                else:
                                    entity = await connected.get_entity(
                                        str(channel_config.get("username") or channel_ref).lstrip("@")
                                    )
                                break
                            except Exception as exc:
                                last_resolve_error = exc
                                message = str(exc).lower()
                                if "database is locked" in message or "locked" in message:
                                    await asyncio.sleep(0.5 * attempt)
                                    connected = await _connect_client()
                                    continue
                                break
                        if entity is None:
                            raise RuntimeError(last_resolve_error or "telegram_channel_resolve_failed")
                        resolved_entity_id = int(getattr(entity, "id", 0) or 0)
                        resolved_telegram_id = _botapi_channel_id_from_telethon_entity_id(resolved_entity_id)
                        resolved_username = str(getattr(entity, "username", None) or channel_config.get("username") or "").strip() or None
                        payload = {
                            "telegram_id": resolved_telegram_id,
                            "title": str(
                                channel_config.get("title")
                                or getattr(entity, "title", None)
                                or resolved_username
                                or channel_ref
                            ),
                            "username": resolved_username,
                            "source_kind": "vacancy",
                            "is_active": True,
                        }
                with engine.begin() as connection:
                    connection.execute(query, payload)
                ensured += 1
                existing_ids.add(int(payload["telegram_id"]))
                username_key = _normalize_telegram_username_key(payload.get("username") or "")
                if username_key:
                    existing_by_username[username_key] = int(payload["telegram_id"])
            except Exception as exc:
                errors.append(f"{channel_config.get('channel_ref')}: {exc}")
    finally:
        if client is not None:
            try:
                await client.disconnect()
            except Exception:
                pass

    try:
        ensured += _activate_known_vacancy_channels(engine)
    except Exception as exc:
        errors.append(f"telegram_known_vacancy_channels_activate_failed: {exc}")

    if ensured or errors:
        write_audit_event(
            engine,
            event_type="telegram.default_vacancy_channels.ensure",
            entity_type="telegram_channel",
            payload={
                "configured": len(DEFAULT_TELEGRAM_VACANCY_CHANNELS),
                "ensured": ensured,
                "errors": errors[:10],
            },
        )

    return {"configured": len(DEFAULT_TELEGRAM_VACANCY_CHANNELS), "ensured": ensured, "errors": errors}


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

    reparsed_source = dict(vacancy)
    # Rebuild from the source text, not from the possibly stale DB role.
    reparsed_source["role"] = None
    reparsed_source["stack"] = []
    normalized = extraction_use_cases.normalize_vacancy_item(reparsed_source, raw_text)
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
    specialists = _list_specialists_for_rebuild_mapping(engine, own_bench_url=own_bench_url)
    processed_vacancies = 0
    updated_matches = 0
    removed_matches = 0
    replaced_matches = 0
    skipped_empty_matches = 0
    processed_vacancy_ids: list[str] = []
    next_match_rows: list[dict[str, object]] = []
    page_size = 250
    offset = 0
    remaining = None if int(limit or 0) <= 0 else max(1, int(limit))
    _dedupe_match_rows(engine)
    vacancies_for_matching: list[dict[str, object]] = []
    while True:
        batch_limit = page_size if remaining is None else min(page_size, remaining)
        vacancy_batch = list_vacancies(engine, limit=batch_limit, offset=offset, pipeline_stage="all")
        if not vacancy_batch:
            break
        for vacancy in vacancy_batch:
            vacancy = _repair_saved_vacancy_for_matching(engine, vacancy)
            vacancies_for_matching.append(vacancy)
            vacancy_id = str(vacancy["id"])
            processed_vacancy_ids.append(vacancy_id)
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

            # For the stored matching map we must evaluate the full visible bench:
            # vector/top-N preselection is useful for quick previews, but it can hide
            # valid partner specialists from the persisted matches table.
            candidate_pool = _merge_hits_by_id(vector_hits, specialists)
            ranked_hits, _ = matching_use_cases.rank_specialist_hits(vacancy, candidate_pool)
            ranked_hits = [hit for hit in ranked_hits if matching_use_cases.passes_match_threshold(hit)]
            if not ranked_hits:
                skipped_empty_matches += 1
                processed_vacancies += 1
                continue
            for rank, hit in enumerate(ranked_hits, start=1):
                next_match_rows.append(
                    {
                        "vacancy_id": vacancy_id,
                        "specialist_id": str(hit["id"]),
                        "score": float(hit.get("sim") or 0.0),
                        "rank": rank,
                    }
                )
            processed_vacancies += 1
            updated_matches += len(ranked_hits)
        offset += len(vacancy_batch)
        if remaining is not None:
            remaining -= len(vacancy_batch)
            if remaining <= 0:
                break
        if len(vacancy_batch) < batch_limit:
            break
    specialist_coverage_matches = _append_best_specialist_coverage_matches(
        vacancies=vacancies_for_matching,
        specialists=specialists,
        match_rows=next_match_rows,
    )
    replace_result = matching_use_cases.replace_matches_for_rebuild(
        engine,
        vacancy_ids=[],
        match_rows=next_match_rows,
    )
    updated_matches = replace_result["updated_matches"]
    removed_matches = replace_result["removed_matches"]
    replaced_matches = replace_result["replaced_matches"]
>>>>>>> gitlab-backend/master

    write_audit_event(
        engine,
        event_type="matching.rebuild",
        entity_type="system",
<<<<<<< HEAD
        payload={"processed_vacancies": processed_vacancies, "updated_matches": updated_matches},
    )
    return MatchingRebuildResponse(status="ok", processed_vacancies=processed_vacancies, updated_matches=updated_matches)


@router.get("/overview", response_model=AdminOverviewResponse)
=======
        payload={
            "processed_vacancies": processed_vacancies,
            "updated_matches": updated_matches,
            "removed_matches": removed_matches,
            "replaced_matches": replaced_matches,
            "skipped_empty_matches": skipped_empty_matches,
            "specialist_coverage_matches": specialist_coverage_matches,
            "limit": int(limit or 0),
        },
    )
    return MatchingRebuildResponse(
        status="ok",
        processed_vacancies=processed_vacancies,
        updated_matches=updated_matches,
        removed_matches=removed_matches,
        replaced_matches=replaced_matches,
    )


def _run_matching_rebuild_background(job_id: str, limit: int = FULL_REFRESH_LIMIT) -> None:
    engine = get_engine()
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'processing',
                    started_at = COALESCE(started_at, NOW()),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id},
        )
    try:
        _prune_stale_matches(engine)
        result = _rebuild_matching_now(engine, limit=limit)
        complete_job(engine, job_id, result.model_dump())
    except Exception as exc:
        write_audit_event(
            engine,
            event_type="matching.rebuild_background_failed",
            entity_type="job",
            entity_id=job_id,
            payload={"limit": limit, "error": str(exc)},
        )
        fail_job(engine, job_id, error=f"{type(exc).__name__}: {exc}", retryable=False)


def _rebuild_matching_background(limit: int = FULL_REFRESH_LIMIT) -> None:
    engine = get_engine()
    try:
        _prune_stale_matches(engine)
        _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        write_audit_event(
            engine,
            event_type="matching.rebuild_background_failed",
            entity_type="system",
            payload={"limit": limit, "error": str(exc)},
        )


def _run_full_refresh_background(job_id: str, limit: int = FULL_REFRESH_LIMIT, reset_vacancies: bool = True) -> None:
    engine = get_engine()
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'processing',
                    started_at = COALESCE(started_at, NOW()),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id},
        )
    errors: list[str] = []
    own_bench_job_id: str | None = None
    partner_sync_job_id: str | None = None
    vacancy_reset_summary: dict[str, int | bool] = {
        "done": False,
        "skipped": False,
        "tg_raw_messages": 0,
        "reset_vacancies": 0,
        "reset_vacancy_sources": 0,
        "reset_matches": 0,
    }
    telegram_backfill_channels = 0
    telegram_backfill_saved_messages = 0
    telegram_selected_messages = 0
    telegram_imported_vacancies = 0
    closed_vacancies = 0
    hidden_unmapped_vacancies = 0
    hidden_unmapped_specialists = 0
    restored_table_specialists = 0
    stale_matches_removed = 0
    promoted_inbox_vacancies = 0
    rebuild_result = MatchingRebuildResponse(status="skipped")
    inline_bench_sync = _full_refresh_inline_bench_sync_enabled()

    try:
        source_url = get_effective_setting(
            engine,
            OWN_BENCH_SOURCE_URL_KEY,
            "OWN_BENCH_SOURCE_URL",
            OWN_BENCH_DEFAULT_URL,
        )
        if source_url:
            own_bench_job = enqueue_own_bench_sync(
                engine,
                source_url=source_url,
                dedupe_key=f"own_bench_sync:full_refresh:{job_id}",
                reason="full_refresh_background",
            )
            own_bench_job_id = own_bench_job.id
            if inline_bench_sync:
                own_bench_job = _execute_admin_job_inline(engine, own_bench_job, event_prefix="own_bench_sync")
                if own_bench_job.status != "completed":
                    errors.append(f"own_bench_sync_failed: {own_bench_job.error or own_bench_job.status}")
    except Exception as exc:
        errors.append(f"own_bench_sync_failed: {exc}")

    try:
        source_url = get_effective_partner_companies_source_url(engine)
        source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
        if source_url:
            partner_sync_job = enqueue_partner_companies_sync(
                engine,
                source_url=source_url,
                source_urls=source_urls,
                dedupe_key=f"partner_companies_sync:full_refresh:{job_id}",
                reason="full_refresh_background",
            )
            partner_sync_job_id = partner_sync_job.id
            if inline_bench_sync:
                partner_sync_job = _execute_admin_job_inline(engine, partner_sync_job, event_prefix="partner_sync")
                if partner_sync_job.status != "completed":
                    errors.append(f"partner_sync_failed: {partner_sync_job.error or partner_sync_job.status}")
    except Exception as exc:
        errors.append(f"partner_sync_failed: {exc}")

    try:
        default_channels_result = _run_async_compatible(_ensure_default_telegram_vacancy_channels(engine))
        errors.extend(
            f"telegram_default_channel_failed: {error}"
            for error in list(default_channels_result.get("errors") or [])[:10]
        )
    except Exception as exc:
        errors.append(f"telegram_default_channels_failed: {exc}")

    try:
        backfill_result = _run_complete_telegram_backfill(force_from_latest=reset_vacancies)
        telegram_backfill_channels = int(backfill_result.get("channels") or 0)
        telegram_backfill_saved_messages = int(backfill_result.get("saved_messages") or 0)
        _append_backfill_errors(errors, backfill_result)
    except asyncio.TimeoutError:
        errors.append(f"telegram_backfill_timeout: Telegram did not respond within {TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC}s")
    except Exception as exc:
        errors.append(f"telegram_backfill_failed: {exc}")

    if reset_vacancies:
        vacancy_reset_summary = _skip_destructive_vacancy_reset(
            engine,
            reason="full_refresh_keeps_existing_vacancies_until_import_finishes",
        )

    inbox_cutoff = datetime.now(timezone.utc)

    try:
        import_limit = FULL_REFRESH_IMPORT_LIMIT if reset_vacancies else TELEGRAM_REFRESH_IMPORT_LIMIT
        include_existing = bool(vacancy_reset_summary.get("done"))
        telegram_result = import_telegram_vacancies(
            limit=import_limit,
            include_existing=include_existing,
            pipeline_stage="inbox",
        )
        telegram_selected_messages = int(telegram_result.selected_messages or 0)
        telegram_imported_vacancies = int(telegram_result.imported_vacancies or 0)
        errors.extend(telegram_result.errors[:20])
    except Exception as exc:
        errors.append(f"telegram_import_failed: {exc}")

    # Promote only pre-existing inbox rows so today's imports stay on «Новые».
    promoted_inbox_vacancies = _promote_inbox_vacancies_safe(engine, errors, older_than=inbox_cutoff)

    _append_refresh_sanity_warnings(
        errors,
        reset_vacancies=reset_vacancies,
        telegram_backfill_channels=telegram_backfill_channels,
        telegram_backfill_saved_messages=telegram_backfill_saved_messages,
        telegram_selected_messages=telegram_selected_messages,
        telegram_imported_vacancies=telegram_imported_vacancies,
        newest_message_age_days=_newest_telegram_message_age_days(engine),
    )

    try:
        reconcile_result = reconcile_vacancy_statuses(limit=FULL_REFRESH_IMPORT_LIMIT)
        closed_vacancies = int(reconcile_result.closed_vacancies or 0)
    except Exception as exc:
        errors.append(f"vacancy_reconcile_failed: {exc}")

    try:
        hidden_unmapped_vacancies = int(hide_unmapped_vacancies(engine).get("hidden") or 0)
        restored_table_specialists = int(reactivate_table_specialists(engine).get("restored") or 0)
        hidden_unmapped_specialists = int(hide_specialists_without_cv(engine).get("hidden") or 0)
    except Exception as exc:
        errors.append(f"dictionary_purge_failed: {exc}")

    try:
        stale_matches_removed = _prune_stale_matches(engine)
        rebuild_result = _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        errors.append(f"matching_rebuild_failed: {exc}")

    result = {
        "status": "ok" if not errors else "partial",
        "own_bench_job_id": own_bench_job_id,
        "partner_sync_job_id": partner_sync_job_id,
        "bench_sync_inline": inline_bench_sync,
        "vacancy_reset_done": bool(vacancy_reset_summary.get("done")),
        "vacancy_reset_skipped": bool(vacancy_reset_summary.get("skipped")),
        "tg_raw_messages": int(vacancy_reset_summary.get("tg_raw_messages") or 0),
        "reset_vacancies": int(vacancy_reset_summary.get("reset_vacancies") or 0),
        "reset_vacancy_sources": int(vacancy_reset_summary.get("reset_vacancy_sources") or 0),
        "reset_matches": int(vacancy_reset_summary.get("reset_matches") or 0),
        "telegram_selected_messages": telegram_selected_messages,
        "telegram_backfill_channels": telegram_backfill_channels,
        "telegram_backfill_saved_messages": telegram_backfill_saved_messages,
        "telegram_imported_vacancies": telegram_imported_vacancies,
        "closed_vacancies": closed_vacancies,
        "hidden_unmapped_vacancies": hidden_unmapped_vacancies,
        "hidden_unmapped_specialists": hidden_unmapped_specialists,
        "restored_table_specialists": restored_table_specialists,
        "stale_matches_removed": stale_matches_removed,
        "promoted_inbox_vacancies": promoted_inbox_vacancies,
        "processed_vacancies": rebuild_result.processed_vacancies,
        "updated_matches": rebuild_result.updated_matches,
        "removed_matches": rebuild_result.removed_matches,
        "replaced_matches": rebuild_result.replaced_matches,
        "matching_rebuild_started": rebuild_result.status == "ok",
        "errors": errors[:20],
    }
    write_audit_event(
        engine,
        event_type="project.full_refresh.background_finished",
        entity_type="system",
        entity_id=job_id,
        payload=result,
    )
    if rebuild_result.status == "ok":
        complete_job(engine, job_id, result)
    else:
        fail_job(engine, job_id, error="; ".join(errors[:5]) or "matching_rebuild_skipped", retryable=False)


@router.get("/overview", response_model=AdminOverviewResponse, dependencies=[Depends(require_admin_user)])
>>>>>>> gitlab-backend/master
def get_admin_overview() -> AdminOverviewResponse:
    engine = get_engine()
    db_ok = ping_db()
    return AdminOverviewResponse(
        status="ok" if db_ok else "degraded",
        database="ok" if db_ok else "down",
        counts=_load_counts(engine),
        jobs=get_job_counts(engine),
        own_bench=get_sync_status(engine),
<<<<<<< HEAD
=======
        activity=load_dashboard_activity(engine),
>>>>>>> gitlab-backend/master
        recent_imports=list_recent_imports(engine, limit=10),
        recent_sources=list_recent_sources(engine, limit=10),
    )


<<<<<<< HEAD
@router.post("/jobs/own-bench-sync", response_model=ImportJobAcceptedResponse)
def run_own_bench_sync() -> ImportJobAcceptedResponse:
    engine = get_engine()
    source_url = str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
    if not source_url:
        raise HTTPException(status_code=400, detail="own_bench_source_url_not_configured")
    job = enqueue_own_bench_sync(engine, source_url=source_url, reason="manual_api")
    write_audit_event(
        engine,
        event_type="own_bench_sync.enqueued",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url},
=======
@router.post("/jobs/own-bench-sync", response_model=ImportJobAcceptedResponse, dependencies=[Depends(require_admin_user)])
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
>>>>>>> gitlab-backend/master
    )
    return ImportJobAcceptedResponse(job_id=job.id, status=job.status)


<<<<<<< HEAD
@router.post("/jobs/partner-sync", response_model=ImportJobAcceptedResponse)
def run_partner_sync() -> ImportJobAcceptedResponse:
    engine = get_engine()
    source_url = get_effective_setting(
        engine,
        PARTNER_COMPANIES_SOURCE_URL_KEY,
        "PARTNER_COMPANIES_SOURCE_URL",
        PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    )
=======
@router.post("/jobs/partner-sync", response_model=ImportJobAcceptedResponse, dependencies=[Depends(require_admin_user)])
def run_partner_sync() -> ImportJobAcceptedResponse:
    engine = get_engine()
    source_url = get_effective_partner_companies_source_url(engine)
>>>>>>> gitlab-backend/master
    if not source_url:
        raise HTTPException(status_code=400, detail="partner_companies_source_url_not_configured")
    source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
    job = enqueue_partner_companies_sync(engine, source_url=source_url, source_urls=source_urls, reason="manual_api")
<<<<<<< HEAD
    write_audit_event(
        engine,
        event_type="partner_sync.enqueued",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url, "source_urls_count": len(source_urls)},
=======
    job = _execute_admin_job_inline(engine, job, event_prefix="partner_sync")
    write_audit_event(
        engine,
        event_type="partner_sync.manual_api",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url, "source_urls_count": len(source_urls), "status": job.status, "error": job.error},
>>>>>>> gitlab-backend/master
    )
    return ImportJobAcceptedResponse(job_id=job.id, status=job.status)


@router.get("/partner-bench-sources", response_model=PartnerBenchSourceListResponse)
def list_partner_bench_sources() -> PartnerBenchSourceListResponse:
    engine = get_engine()
    source_fetcher = get_source_fetcher()
<<<<<<< HEAD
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
=======
    registry_url = get_effective_partner_companies_source_url(engine)
    items_by_key: dict[str, dict[str, str]] = {}

    def normalize_url(value: object) -> str:
        return re.sub(r"[#?].*$", "", str(value or "").strip()).rstrip("/").lower()

    registry_urls = {
        normalize_url(registry_url),
        normalize_url(PARTNER_COMPANIES_REGISTRY_CURRENT_URL),
        *(normalize_url(value) for value in LEGACY_PARTNER_COMPANIES_REGISTRY_URLS),
    }

    def is_supported_bench_source_url(value: object) -> bool:
        source_url_text = str(value or "").strip()
        if not source_url_text:
            return False
        if normalize_url(source_url_text) in registry_urls:
            return False
        return classify_url(source_url_text) in {
            "google_sheet",
            "google_doc",
            "google_drive_file",
            "yandex_disk_public",
            "direct_pdf",
            "direct_docx",
            "direct_xlsx",
            "direct_csv",
            "direct_txt",
        }

    def is_generic_name(value: object) -> bool:
        text_value = str(value or "").strip().lower()
        return (
            not text_value
            or text_value in {"web_api", "google_sheet", "партнерский бенч", "партнёрский бенч"}
            or text_value.startswith("google sheet ")
            or text_value.startswith("external source kind:")
            or text_value in {"t.me", "telegram.me"}
            or re.fullmatch(r"[a-z0-9.-]+\.(ru|com|net|org|tech|dev|io)", text_value, flags=re.IGNORECASE)
        )

    def fallback_name_from_url(source_url: str) -> str:
        raw = str(source_url or "").strip()
        if not raw:
            return ""
        match = re.search(r"/spreadsheets/d/([^/?#]+)", raw, re.IGNORECASE)
        if match:
            return f"Google Sheet {match.group(1)[:8]}"
        match = re.search(r"name=([^&#]+)", raw, re.IGNORECASE)
        if match:
            try:
                from urllib.parse import unquote

                decoded = unquote(match.group(1)).strip()
                if decoded:
                    return decoded.rsplit(".", 1)[0]
            except Exception:
                pass
        match = re.search(r"https?://([^/?#]+)", raw, re.IGNORECASE)
        return match.group(1) if match else raw[:80]

    def add_item(name: object, source_url: object = "", source_registry_url: object = registry_url) -> None:
        source_url_text = str(source_url or "").strip()
        name_text = _normalize_company_name(str(name or "").strip()) or resolve_known_bench_partner_name_by_url(source_url_text)
        if not is_supported_bench_source_url(source_url_text) and not is_known_bench_partner_name(name_text):
            return
        if is_generic_name(name_text) or not is_known_bench_partner_name(name_text):
            return
        if not source_url_text and any(str(existing.get("name") or "").lower() == name_text.lower() for existing in items_by_key.values()):
            return
        key = normalize_url(source_url_text) if source_url_text else f"name:{name_text.lower()}"
        if not key:
            return
        payload = {
            "name": name_text,
            "source_url": source_url_text,
            "registry_url": str(source_registry_url or ""),
        }
        existing = items_by_key.get(key)
        if not existing:
            items_by_key[key] = payload
            return
        if is_generic_name(existing.get("name")) and not is_generic_name(payload.get("name")):
            existing["name"] = payload["name"]
        if not existing.get("source_url") and payload.get("source_url"):
            existing["source_url"] = payload["source_url"]
        if not existing.get("registry_url") and payload.get("registry_url"):
            existing["registry_url"] = payload["registry_url"]

    registry_source_entries = extract_partner_company_sources_from_sheet(registry_url, source_fetcher) if registry_url else []
    if registry_source_entries:
        for entry in registry_source_entries:
            add_item(entry.get("name"), entry.get("source_url"), entry.get("registry_url"))

    if not registry_source_entries:
        try:
            with engine.begin() as c:
                rows = c.execute(
                    text(
                        """
                        SELECT canonical_name AS name, source_url
                        FROM partner_companies
                        WHERE NULLIF(TRIM(canonical_name), '') IS NOT NULL
                        ORDER BY mentions_count DESC, canonical_name ASC
                        """
                    )
                ).mappings().all()
            for row in rows:
                add_item(row.get("name"), row.get("source_url"), registry_url)
        except Exception:
            pass

        try:
            with engine.begin() as c:
                rows = c.execute(
                    text(
                        """
                        SELECT DISTINCT
                          COALESCE(
                            source_meta->>'partner_name',
                            source_meta->>'partner',
                            source_meta->>'company_name',
                            source_meta->>'company',
                            source_meta->>'chat_title',
                            chat_title
                          ) AS name,
                          COALESCE(external_url, source_meta->>'external_url', source_meta->>'source_url') AS source_url
                        FROM sources
                        WHERE entity_type = 'specialist'
                          AND (
                            source_meta ? 'partner_name'
                            OR source_meta ? 'partner'
                            OR source_meta ? 'company_name'
                            OR source_meta ? 'company'
                            OR source_meta ? 'chat_title'
                            OR NULLIF(TRIM(chat_title), '') IS NOT NULL
                            OR NULLIF(TRIM(COALESCE(external_url, source_meta->>'external_url', source_meta->>'source_url')), '') IS NOT NULL
                          )
                        """
                    )
                ).mappings().all()
            for row in rows:
                add_item(row.get("name"), row.get("source_url"), registry_url)
        except Exception:
            pass

        for source_url in get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY):
            add_item("", source_url, registry_url)
        for source_url in DEFAULT_PARTNER_BENCH_SOURCE_URLS:
            add_item("", source_url, registry_url)
        for name in BENCH_PARTNER_CANONICAL_NAME_SET:
            add_item(name, "", registry_url)

    items_by_name: dict[str, dict[str, str]] = {}
    for item in items_by_key.values():
        name_key = str(item.get("name") or "").strip().lower()
        if not name_key or is_generic_name(item.get("name")):
            continue
        existing = items_by_name.get(name_key)
        if not existing or (not existing.get("source_url") and item.get("source_url")):
            items_by_name[name_key] = item

    items = [
        PartnerBenchSourceItem(**item)
        for item in sorted(items_by_name.values(), key=lambda value: str(value.get("name") or "").lower())
>>>>>>> gitlab-backend/master
    ]
    return PartnerBenchSourceListResponse(items=items)


<<<<<<< HEAD
@router.post("/dev/seed-demo")
=======
@router.post("/dev/seed-demo", dependencies=[Depends(require_admin_user)])
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
=======
    _activate_known_vacancy_channels(engine)
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
    return TelegramChannelListResponse(items=[TelegramChannelItem(**dict(row)) for row in rows])


@router.post("/telegram/channels", response_model=TelegramChannelItem)
def upsert_telegram_channel(payload: TelegramChannelUpsertRequest) -> TelegramChannelItem:
    engine = get_engine()
    resolved_payload = asyncio.run(_resolve_telegram_channel_payload(payload))
=======
    items = [dict(row) for row in rows]
    seen_keys: set[str] = set()

    def remember_channel(value: dict[str, object]) -> None:
        for key_name in ("telegram_id", "username", "channel_ref"):
            raw_value = str(value.get(key_name) or "").strip().lower()
            if raw_value:
                seen_keys.add(f"{key_name}:{raw_value}")

    for item in items:
        remember_channel(item)

    for channel_config in DEFAULT_TELEGRAM_VACANCY_CHANNELS:
        default_item = {
            "telegram_id": channel_config.get("telegram_id"),
            "title": str(channel_config.get("title") or channel_config.get("username") or channel_config.get("channel_ref") or "").strip(),
            "username": channel_config.get("username"),
            "channel_ref": channel_config.get("channel_ref"),
            "source_kind": channel_config.get("source_kind") or "vacancy",
            "is_active": bool(channel_config.get("is_active", True)),
            "last_message_id": 0,
            "added_at": None,
            "updated_at": None,
        }
        candidate_keys = {
            f"{key_name}:{str(default_item.get(key_name) or '').strip().lower()}"
            for key_name in ("telegram_id", "username", "channel_ref")
            if str(default_item.get(key_name) or "").strip()
        }
        if candidate_keys and seen_keys.intersection(candidate_keys):
            continue
        remember_channel(default_item)
        items.append(default_item)

    return TelegramChannelListResponse(items=[TelegramChannelItem(**item) for item in items])


@router.post("/telegram/channels", response_model=TelegramChannelItem, dependencies=[Depends(require_admin_user)])
def upsert_telegram_channel(payload: TelegramChannelUpsertRequest) -> TelegramChannelItem:
    engine = get_engine()
    resolved_payload = _run_async_compatible(_resolve_telegram_channel_payload(payload))
>>>>>>> gitlab-backend/master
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


<<<<<<< HEAD
@router.post("/telegram/import-vacancies", response_model=TelegramImportResponse)
def import_telegram_vacancies(limit: int = 200) -> TelegramImportResponse:
    engine = get_engine()
=======
@router.delete("/telegram/channels/{telegram_id}", dependencies=[Depends(require_admin_user)])
def delete_telegram_channel(telegram_id: int) -> dict[str, object]:
    engine = get_engine()
    with engine.begin() as connection:
        result = connection.execute(
            text("DELETE FROM channels WHERE telegram_id = :telegram_id"),
            {"telegram_id": telegram_id},
        )
    write_audit_event(
        engine,
        event_type="telegram.channel.delete",
        entity_type="telegram_channel",
        entity_id=str(telegram_id),
        payload={"telegram_id": telegram_id, "deleted": int(result.rowcount or 0) > 0},
    )
    return {"status": "ok", "telegram_id": telegram_id, "deleted": int(result.rowcount or 0) > 0}


@router.post("/telegram/import-vacancies", response_model=TelegramImportResponse, dependencies=[Depends(require_admin_user)])
def import_telegram_vacancies(
    limit: int = 200,
    include_existing: bool = False,
    pipeline_stage: str = "inbox",
) -> TelegramImportResponse:
    engine = get_engine()
    _activate_known_vacancy_channels(engine)
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
          raw.attachment_path,
          raw.attachment_type,
=======
          raw.raw_entities,
          raw.attachment_path,
          raw.attachment_type,
          ch.username AS channel_username,
>>>>>>> gitlab-backend/master
          ch.source_kind
        FROM tg_messages_raw raw
        JOIN channels ch ON ch.telegram_id = raw.channel_id
        WHERE ch.is_active = TRUE
<<<<<<< HEAD
          AND COALESCE(ch.source_kind, 'chat') = 'vacancy'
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
        rows = connection.execute(query, {"limit": max(1, min(limit, 1000))}).mappings().all()
=======
          AND COALESCE(ch.source_kind, '') <> 'archive'
          AND LOWER(COALESCE(ch.title, '')) NOT LIKE '%archive%'
          AND (
            :include_existing
            OR NOT EXISTS (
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
          )
          AND (
            NOT CAST(:has_exclude AS boolean)
            OR NOT (
              (CAST(raw.channel_id AS text) || ':' || CAST(raw.message_id AS text))
              = ANY(CAST(:exclude_keys AS text[]))
            )
          )
          AND raw.message_date >= (NOW() AT TIME ZONE 'utc') - (CAST(:backfill_days AS integer) * INTERVAL '1 day')
          AND (
            NULLIF(TRIM(raw.raw_text), '') IS NOT NULL
            OR NULLIF(TRIM(raw.attachment_path), '') IS NOT NULL
          )
        ORDER BY
          CASE
            WHEN EXISTS (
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
            ) THEN 1
            ELSE 0
          END,
          raw.message_date DESC NULLS LAST,
          raw.created_at DESC
        LIMIT :limit OFFSET :offset
        """
    )
>>>>>>> gitlab-backend/master

    imported_vacancies = 0
    skipped = 0
    hidden = 0
    errors: list[str] = []
    entity_refs: list[ImportEntityRef] = []
<<<<<<< HEAD

    for row in rows:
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
                "attachment_path": row["attachment_path"],
                "attachment_mime_type": row["attachment_type"],
                "source_kind": row["source_kind"],
            },
        )
        imported_vacancies += summary.vacancies
        skipped += summary.skipped
        hidden += summary.hidden
        errors.extend(summary.errors)
        entity_refs.extend(ImportEntityRef(**ref) for ref in summary.entity_refs if ref.get("entity_type") == "vacancy")
=======
    selected_messages = 0
    total_cap = max(1, min(int(limit), FULL_REFRESH_IMPORT_LIMIT))
    attempted_keys: list[str] = []

    while selected_messages < total_cap:
        batch_limit = min(TELEGRAM_IMPORT_BATCH_SIZE, total_cap - selected_messages)
        # Always page with OFFSET=0 and exclude already-attempted keys. ORDER BY
        # prefers messages without a vacancy source; importing a row would move it
        # in that ordering and break classic OFFSET pagination.
        with engine.begin() as connection:
            rows = connection.execute(
                query,
                {
                    "limit": batch_limit,
                    "offset": 0,
                    "include_existing": bool(include_existing),
                    "backfill_days": TELEGRAM_VACANCY_LOAD_BACKFILL_DAYS,
                    "has_exclude": bool(attempted_keys),
                    "exclude_keys": attempted_keys,
                },
            ).mappings().all()
        if not rows:
            break
        selected_messages += len(rows)
        for row in rows:
            message_key = f"{row['channel_id']}:{row['message_id']}"
            attempted_keys.append(message_key)
            try:
                row_source_kind = str(row["source_kind"] or "").strip().lower()
                is_known_vacancy_channel = _is_default_vacancy_channel(row["channel_id"], row["channel_username"])
                import_source_kind = "vacancy" if is_known_vacancy_channel else (row_source_kind or "vacancy")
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
                        "source_kind": import_source_kind,
                        "forced_type": "VACANCY",
                        "fetch_external_links": not bool(include_existing),
                        "pipeline_stage": pipeline_stage,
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
        if len(rows) < batch_limit:
            break
>>>>>>> gitlab-backend/master

    write_audit_event(
        engine,
        event_type="telegram.vacancies.import_sync",
        entity_type="system",
        payload={
<<<<<<< HEAD
            "selected_messages": len(rows),
=======
            "selected_messages": selected_messages,
>>>>>>> gitlab-backend/master
            "imported_vacancies": imported_vacancies,
            "skipped": skipped,
            "hidden": hidden,
            "errors": errors[:20],
        },
    )
    return TelegramImportResponse(
        status="ok",
<<<<<<< HEAD
        selected_messages=len(rows),
=======
        selected_messages=selected_messages,
>>>>>>> gitlab-backend/master
        imported_vacancies=imported_vacancies,
        skipped=skipped,
        hidden=hidden,
        errors=errors,
        entity_refs=entity_refs,
    )


<<<<<<< HEAD
@router.post("/matching/rebuild", response_model=MatchingRebuildResponse)
def rebuild_matching(limit: int = 200) -> MatchingRebuildResponse:
    engine = get_engine()
    return _rebuild_matching_now(engine, limit=limit)


@router.post("/refresh/full", response_model=FullRefreshResponse)
def refresh_full(limit: int = 500) -> FullRefreshResponse:
=======
def _run_telegram_vacancy_load_now(
    engine,
    *,
    limit: int = FULL_REFRESH_IMPORT_LIMIT,
    rebuild_matching: bool = True,
) -> dict[str, object]:
    errors: list[str] = []
    default_channels_configured = len(DEFAULT_TELEGRAM_VACANCY_CHANNELS)
    default_channels_ensured = 0
    telegram_backfill_channels = 0
    telegram_backfill_saved_messages = 0
    closed_vacancies = 0
    hidden_unmapped_vacancies = 0
    hidden_unmapped_specialists = 0
    restored_table_specialists = 0
    rebuild_result = MatchingRebuildResponse(status="skipped")

    try:
        default_channels_result = _run_async_compatible(_ensure_default_telegram_vacancy_channels(engine))
        default_channels_configured = int(
            default_channels_result.get("configured") or default_channels_configured
        )
        default_channels_ensured = int(default_channels_result.get("ensured") or 0)
        errors.extend(
            f"telegram_default_channel_failed: {error}"
            for error in list(default_channels_result.get("errors") or [])[:10]
        )
    except Exception as exc:
        errors.append(f"telegram_default_channels_failed: {exc}")

    try:
        backfill_result = _run_complete_telegram_backfill(force_from_latest=True)
        telegram_backfill_channels = int(backfill_result.get("channels") or 0)
        telegram_backfill_saved_messages = int(backfill_result.get("saved_messages") or 0)
        _append_backfill_errors(errors, backfill_result)
    except asyncio.TimeoutError:
        errors.append(f"telegram_backfill_timeout: Telegram did not respond within {TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC}s")
    except Exception as exc:
        errors.append(f"telegram_backfill_failed: {exc}")

    inbox_cutoff = datetime.now(timezone.utc)

    telegram_result = import_telegram_vacancies(limit=limit, include_existing=False, pipeline_stage="inbox")
    errors.extend(telegram_result.errors[:20])

    promoted_inbox_vacancies = _promote_inbox_vacancies_safe(engine, errors, older_than=inbox_cutoff)

    _append_refresh_sanity_warnings(
        errors,
        reset_vacancies=True,
        telegram_backfill_channels=telegram_backfill_channels,
        telegram_backfill_saved_messages=telegram_backfill_saved_messages,
        telegram_selected_messages=int(telegram_result.selected_messages or 0),
        telegram_imported_vacancies=int(telegram_result.imported_vacancies or 0),
        newest_message_age_days=_newest_telegram_message_age_days(engine),
    )

    try:
        reconcile_result = reconcile_vacancy_statuses(limit=FULL_REFRESH_IMPORT_LIMIT)
        closed_vacancies = int(reconcile_result.closed_vacancies or 0)
    except Exception as exc:
        errors.append(f"vacancy_reconcile_failed: {exc}")

    try:
        hidden_unmapped_vacancies = int(hide_unmapped_vacancies(engine).get("hidden") or 0)
        restored_table_specialists = int(reactivate_table_specialists(engine).get("restored") or 0)
        hidden_unmapped_specialists = int(hide_specialists_without_cv(engine).get("hidden") or 0)
    except Exception as exc:
        errors.append(f"dictionary_purge_failed: {exc}")

    if rebuild_matching:
        try:
            _prune_stale_matches(engine)
            rebuild_result = _rebuild_matching_now(engine, limit=FULL_REFRESH_LIMIT)
        except Exception as exc:
            errors.append(f"matching_rebuild_failed: {exc}")

    write_audit_event(
        engine,
        event_type="telegram.vacancies.load",
        entity_type="system",
        payload={
            "default_channels_ensured": default_channels_ensured,
            "default_channels_configured": default_channels_configured,
            "telegram_backfill_channels": telegram_backfill_channels,
            "telegram_backfill_saved_messages": telegram_backfill_saved_messages,
            "selected_messages": telegram_result.selected_messages,
            "imported_vacancies": telegram_result.imported_vacancies,
            "skipped": telegram_result.skipped,
            "hidden": telegram_result.hidden,
            "closed_vacancies": closed_vacancies,
            "hidden_unmapped_vacancies": hidden_unmapped_vacancies,
            "hidden_unmapped_specialists": hidden_unmapped_specialists,
            "promoted_inbox_vacancies": promoted_inbox_vacancies,
            "rebuild_matching": rebuild_matching,
            "processed_vacancies": rebuild_result.processed_vacancies,
            "updated_matches": rebuild_result.updated_matches,
            "errors": errors[:20],
        },
    )
    return {
        "status": "ok" if not errors else "partial",
        "selected_messages": telegram_result.selected_messages,
        "imported_vacancies": telegram_result.imported_vacancies,
        "skipped": telegram_result.skipped,
        "hidden": telegram_result.hidden,
        "default_channels_configured": default_channels_configured,
        "default_channels_ensured": default_channels_ensured,
        "telegram_backfill_channels": telegram_backfill_channels,
        "telegram_backfill_saved_messages": telegram_backfill_saved_messages,
        "closed_vacancies": closed_vacancies,
        "hidden_unmapped_vacancies": hidden_unmapped_vacancies,
        "hidden_unmapped_specialists": hidden_unmapped_specialists,
        "restored_table_specialists": restored_table_specialists,
        "promoted_inbox_vacancies": promoted_inbox_vacancies,
        "rebuild_matching": rebuild_matching,
        "processed_vacancies": rebuild_result.processed_vacancies,
        "updated_matches": rebuild_result.updated_matches,
        "removed_matches": rebuild_result.removed_matches,
        "replaced_matches": rebuild_result.replaced_matches,
        "matching_rebuild_started": rebuild_result.status == "ok",
        "errors": errors[:50],
        "entity_refs": [
            ref.model_dump() if hasattr(ref, "model_dump") else dict(ref)
            for ref in (telegram_result.entity_refs or [])
        ],
    }


def _run_telegram_vacancy_load_background(
    job_id: str,
    limit: int = FULL_REFRESH_IMPORT_LIMIT,
    rebuild_matching: bool = True,
) -> None:
    engine = get_engine()
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'processing',
                    started_at = COALESCE(started_at, NOW()),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id},
        )
    try:
        result = _run_telegram_vacancy_load_now(engine, limit=limit, rebuild_matching=rebuild_matching)
        blocker = _telegram_vacancy_load_blocker(
            result,
            newest_message_age_days=_newest_telegram_message_age_days(engine),
        )
        if blocker:
            write_audit_event(
                engine,
                event_type="telegram.vacancies.load_blocked",
                entity_type="job",
                entity_id=job_id,
                payload={**result, "blocker": blocker},
            )
            fail_job(engine, job_id, error=blocker, retryable=False)
            return
        complete_job(engine, job_id, result)
    except Exception as exc:
        fail_job(engine, job_id, error=f"{type(exc).__name__}: {exc}", retryable=False)


@router.post("/telegram/load-vacancies", response_model=TelegramImportResponse, dependencies=[Depends(require_admin_user)])
def load_telegram_vacancies(
    background_tasks: BackgroundTasks,
    limit: int = FULL_REFRESH_IMPORT_LIMIT,
    rebuild_matching: bool = True,
    run_inline: bool = False,
) -> TelegramImportResponse:
    engine = get_engine()
    if not run_inline:
        job = enqueue_job(
            engine,
            kind="telegram_vacancy_load",
            payload={"limit": limit, "rebuild_matching": rebuild_matching},
            max_attempts=1,
        )
        background_tasks.add_task(_run_telegram_vacancy_load_background, job.id, limit, rebuild_matching)
        write_audit_event(
            engine,
            event_type="telegram.vacancies.load_queued",
            entity_type="job",
            entity_id=job.id,
            payload={"limit": limit, "rebuild_matching": rebuild_matching},
        )
        return TelegramImportResponse(
            status="queued",
            load_vacancies_job_id=job.id,
            load_vacancies_background_started=True,
        )

    result = _run_telegram_vacancy_load_now(engine, limit=limit, rebuild_matching=rebuild_matching)
    blocker = _telegram_vacancy_load_blocker(
        result,
        newest_message_age_days=_newest_telegram_message_age_days(engine),
    )
    if blocker:
        raise HTTPException(status_code=500, detail=blocker)
    return TelegramImportResponse(**result)


@router.post("/telegram/test-inbox-vacancy", response_model=TestInboxVacancyResponse, dependencies=[Depends(require_admin_user)])
def create_test_inbox_vacancy() -> TestInboxVacancyResponse:
    """Create one synthetic Telegram vacancy in inbox for UI verification."""
    engine = get_engine()
    repo = get_repo()
    ollama = get_ollama_client()
    source_fetcher = get_source_fetcher()
    stamp = int(time.time())
    message_id = stamp % 2_000_000_000
    source_title = "Matcher Test Inbox"
    message_url = f"https://t.me/matcher_test_inbox/{message_id}"
    raw_text = (
        "Вакансия: Python Developer\n"
        "Грейд: Middle\n"
        "Ставка: 3200 руб/час\n"
        "Локация: Remote\n"
        "Стек: Python, FastAPI, PostgreSQL\n"
        "Описание: Тестовая вакансия для проверки вкладки «Новые вакансии»."
    )
    summary = import_use_cases.process_telegram_import(
        f"telegram_test_inbox_{stamp}",
        engine=engine,
        repo=repo,
        ollama=ollama,
        source_fetcher=source_fetcher,
        payload={
            "channel_id": -100999000111,
            "message_id": message_id,
            "chat_title": source_title,
            "sender_name": "matcher-test",
            "message_url": message_url,
            "message_date": datetime.now(timezone.utc).isoformat(),
            "raw_text": raw_text,
            "source_kind": "vacancy",
            "forced_type": "VACANCY",
            "pipeline_stage": "inbox",
            "fetch_external_links": False,
        },
    )
    vacancy_id = next(
        (
            str(ref.get("entity_id") or "")
            for ref in (summary.entity_refs or [])
            if str(ref.get("entity_type") or "") == "vacancy" and ref.get("entity_id")
        ),
        None,
    )
    write_audit_event(
        engine,
        event_type="telegram.vacancies.test_inbox",
        entity_type="vacancy",
        entity_id=vacancy_id,
        payload={
            "imported_vacancies": summary.vacancies,
            "pipeline_stage": "inbox",
            "message_url": message_url,
            "errors": summary.errors[:10],
        },
    )
    return TestInboxVacancyResponse(
        status="ok" if summary.vacancies > 0 else "failed",
        vacancy_id=vacancy_id,
        pipeline_stage="inbox",
        source_title=source_title,
        imported_vacancies=int(summary.vacancies or 0),
        errors=list(summary.errors or [])[:10],
    )


@router.post("/matching/rebuild", response_model=MatchingRebuildResponse, dependencies=[Depends(require_admin_user)])
def rebuild_matching(background_tasks: BackgroundTasks, limit: int = 0, run_inline: bool = True) -> MatchingRebuildResponse:
    engine = get_engine()
    if not run_inline:
        job = enqueue_job(
            engine,
            kind="matching_rebuild",
            payload={"limit": limit},
            max_attempts=1,
        )
        background_tasks.add_task(_run_matching_rebuild_background, job.id, limit)
        write_audit_event(
            engine,
            event_type="matching.rebuild_queued",
            entity_type="job",
            entity_id=job.id,
            payload={"limit": limit},
        )
        return MatchingRebuildResponse(
            status="queued",
            matching_rebuild_background_started=True,
            matching_rebuild_job_id=job.id,
        )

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


@router.post("/refresh/full", response_model=FullRefreshResponse, dependencies=[Depends(require_admin_user)])
def refresh_full(
    background_tasks: BackgroundTasks,
    limit: int = FULL_REFRESH_LIMIT,
    reset_vacancies: bool = Query(
        True,
        deprecated=True,
        description=(
            "Deprecated: no longer wipes existing vacancies on refresh -- that destructive "
            "reset was disabled (see _skip_destructive_vacancy_reset). Still controls Telegram "
            "backfill depth (force_from_latest) and which import limit is used. Kept only for "
            "backward API compatibility; do not rely on it to clear vacancy data."
        ),
    ),
    run_inline: bool = False,
) -> FullRefreshResponse:
>>>>>>> gitlab-backend/master
    engine = get_engine()
    errors: list[str] = []
    own_bench_job_id: str | None = None
    partner_sync_job_id: str | None = None
<<<<<<< HEAD
    telegram_selected_messages = 0
    telegram_imported_vacancies = 0
    closed_vacancies = 0

    try:
        telegram_result = import_telegram_vacancies(limit=min(max(1, limit), 1000))
=======
    vacancy_reset_summary: dict[str, int | bool] = {
        "done": False,
        "skipped": False,
        "tg_raw_messages": 0,
        "reset_vacancies": 0,
        "reset_vacancy_sources": 0,
        "reset_matches": 0,
    }
    telegram_backfill_channels = 0
    telegram_backfill_saved_messages = 0
    telegram_selected_messages = 0
    telegram_imported_vacancies = 0
    closed_vacancies = 0
    hidden_unmapped_vacancies = 0
    hidden_unmapped_specialists = 0
    restored_table_specialists = 0
    stale_matches_removed = 0
    promoted_inbox_vacancies = 0
    rebuild_result = MatchingRebuildResponse(status="skipped")
    inline_bench_sync = _full_refresh_inline_bench_sync_enabled()

    if not run_inline:
        job = enqueue_job(
            engine,
            kind="full_refresh",
            payload={"limit": limit, "reset_vacancies": reset_vacancies},
            max_attempts=1,
        )
        background_tasks.add_task(_run_full_refresh_background, job.id, limit, reset_vacancies)
        write_audit_event(
            engine,
            event_type="project.full_refresh.queued",
            entity_type="job",
            entity_id=job.id,
            payload={"limit": limit, "reset_vacancies": reset_vacancies},
        )
        return FullRefreshResponse(
            status="queued",
            full_refresh_job_id=job.id,
            full_refresh_background_started=True,
            matching_rebuild_started=False,
        )

    try:
        source_url = get_effective_setting(
            engine,
            OWN_BENCH_SOURCE_URL_KEY,
            "OWN_BENCH_SOURCE_URL",
            OWN_BENCH_DEFAULT_URL,
        )
        if source_url:
            own_bench_job = enqueue_own_bench_sync(
                engine,
                source_url=source_url,
                dedupe_key="own_bench_sync:manual_full_refresh",
                reason="full_refresh",
            )
            own_bench_job_id = own_bench_job.id
            if inline_bench_sync:
                own_bench_job = _execute_admin_job_inline(engine, own_bench_job, event_prefix="own_bench_sync")
                if own_bench_job.status != "completed":
                    errors.append(f"own_bench_sync_failed: {own_bench_job.error or own_bench_job.status}")
    except Exception as exc:
        errors.append(f"own_bench_sync_failed: {exc}")

    try:
        source_url = get_effective_partner_companies_source_url(engine)
        source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
        if source_url:
            partner_sync_job = enqueue_partner_companies_sync(
                engine,
                source_url=source_url,
                source_urls=source_urls,
                dedupe_key="partner_companies_sync:manual_full_refresh",
                reason="full_refresh",
            )
            partner_sync_job_id = partner_sync_job.id
            if inline_bench_sync:
                partner_sync_job = _execute_admin_job_inline(engine, partner_sync_job, event_prefix="partner_sync")
                if partner_sync_job.status != "completed":
                    errors.append(f"partner_sync_failed: {partner_sync_job.error or partner_sync_job.status}")
    except Exception as exc:
        errors.append(f"partner_sync_failed: {exc}")

    try:
        default_channels_result = _run_async_compatible(_ensure_default_telegram_vacancy_channels(engine))
        errors.extend(
            f"telegram_default_channel_failed: {error}"
            for error in list(default_channels_result.get("errors") or [])[:10]
        )
    except Exception as exc:
        errors.append(f"telegram_default_channels_failed: {exc}")

    try:
        backfill_result = _run_complete_telegram_backfill(force_from_latest=reset_vacancies)
        telegram_backfill_channels = int(backfill_result.get("channels") or 0)
        telegram_backfill_saved_messages = int(backfill_result.get("saved_messages") or 0)
        _append_backfill_errors(errors, backfill_result)
    except asyncio.TimeoutError:
        errors.append(f"telegram_backfill_timeout: Telegram did not respond within {TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC}s")
    except Exception as exc:
        errors.append(f"telegram_backfill_failed: {exc}")

    if reset_vacancies:
        vacancy_reset_summary = _skip_destructive_vacancy_reset(
            engine,
            reason="inline_full_refresh_keeps_existing_vacancies_until_import_finishes",
        )

    inbox_cutoff = datetime.now(timezone.utc)

    try:
        import_limit = FULL_REFRESH_IMPORT_LIMIT if reset_vacancies else TELEGRAM_REFRESH_IMPORT_LIMIT
        include_existing = bool(vacancy_reset_summary.get("done"))
        telegram_result = import_telegram_vacancies(
            limit=import_limit,
            include_existing=include_existing,
            pipeline_stage="inbox",
        )
>>>>>>> gitlab-backend/master
        telegram_selected_messages = int(telegram_result.selected_messages or 0)
        telegram_imported_vacancies = int(telegram_result.imported_vacancies or 0)
        errors.extend(telegram_result.errors[:20])
    except Exception as exc:
        errors.append(f"telegram_import_failed: {exc}")

<<<<<<< HEAD
    try:
        reconcile_result = reconcile_vacancy_statuses(limit=5000)
=======
    promoted_inbox_vacancies = _promote_inbox_vacancies_safe(engine, errors, older_than=inbox_cutoff)

    _append_refresh_sanity_warnings(
        errors,
        reset_vacancies=reset_vacancies,
        telegram_backfill_channels=telegram_backfill_channels,
        telegram_backfill_saved_messages=telegram_backfill_saved_messages,
        telegram_selected_messages=telegram_selected_messages,
        telegram_imported_vacancies=telegram_imported_vacancies,
        newest_message_age_days=_newest_telegram_message_age_days(engine),
    )

    try:
        reconcile_result = reconcile_vacancy_statuses(limit=FULL_REFRESH_IMPORT_LIMIT)
>>>>>>> gitlab-backend/master
        closed_vacancies = int(reconcile_result.closed_vacancies or 0)
    except Exception as exc:
        errors.append(f"vacancy_reconcile_failed: {exc}")

    try:
<<<<<<< HEAD
        source_url = str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
        if source_url:
            job = enqueue_own_bench_sync(engine, source_url=source_url, reason="full_refresh")
            own_bench_job_id = job.id
    except Exception as exc:
        errors.append(f"own_bench_sync_enqueue_failed: {exc}")

    try:
        source_url = get_effective_setting(
            engine,
            PARTNER_COMPANIES_SOURCE_URL_KEY,
            "PARTNER_COMPANIES_SOURCE_URL",
            PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
        )
        source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
        if source_url:
            job = enqueue_partner_companies_sync(engine, source_url=source_url, source_urls=source_urls, reason="full_refresh")
            partner_sync_job_id = job.id
    except Exception as exc:
        errors.append(f"partner_sync_enqueue_failed: {exc}")

    stale_matches_removed = _prune_stale_matches(engine)
    rebuild_result = _rebuild_matching_now(engine, limit=limit)

    write_audit_event(
        engine,
        event_type="project.full_refresh",
        entity_type="system",
        payload={
            "telegram_selected_messages": telegram_selected_messages,
            "telegram_imported_vacancies": telegram_imported_vacancies,
            "closed_vacancies": closed_vacancies,
            "stale_matches_removed": stale_matches_removed,
            "processed_vacancies": rebuild_result.processed_vacancies,
            "updated_matches": rebuild_result.updated_matches,
            "own_bench_job_id": own_bench_job_id,
            "partner_sync_job_id": partner_sync_job_id,
=======
        hidden_unmapped_vacancies = int(hide_unmapped_vacancies(engine).get("hidden") or 0)
        restored_table_specialists = int(reactivate_table_specialists(engine).get("restored") or 0)
        hidden_unmapped_specialists = int(hide_specialists_without_cv(engine).get("hidden") or 0)
    except Exception as exc:
        errors.append(f"dictionary_purge_failed: {exc}")

    try:
        stale_matches_removed = _prune_stale_matches(engine)
        rebuild_result = _rebuild_matching_now(engine, limit=limit)
    except Exception as exc:
        errors.append(f"matching_rebuild_failed: {exc}")

    write_audit_event(
        engine,
        event_type="project.full_refresh.completed_inline",
        entity_type="system",
        payload={
            "own_bench_job_id": own_bench_job_id,
            "partner_sync_job_id": partner_sync_job_id,
            "bench_sync_inline": inline_bench_sync,
            "telegram_selected_messages": telegram_selected_messages,
            "telegram_backfill_channels": telegram_backfill_channels,
            "telegram_backfill_saved_messages": telegram_backfill_saved_messages,
            "vacancy_reset": vacancy_reset_summary,
            "telegram_imported_vacancies": telegram_imported_vacancies,
            "closed_vacancies": closed_vacancies,
            "hidden_unmapped_vacancies": hidden_unmapped_vacancies,
            "hidden_unmapped_specialists": hidden_unmapped_specialists,
            "stale_matches_removed": stale_matches_removed,
            "promoted_inbox_vacancies": promoted_inbox_vacancies,
            "processed_vacancies": rebuild_result.processed_vacancies,
            "updated_matches": rebuild_result.updated_matches,
            "removed_matches": rebuild_result.removed_matches,
            "replaced_matches": rebuild_result.replaced_matches,
>>>>>>> gitlab-backend/master
            "errors": errors[:20],
        },
    )
    return FullRefreshResponse(
        status="ok" if not errors else "partial",
<<<<<<< HEAD
        telegram_selected_messages=telegram_selected_messages,
        telegram_imported_vacancies=telegram_imported_vacancies,
        closed_vacancies=closed_vacancies,
        stale_matches_removed=stale_matches_removed,
        processed_vacancies=rebuild_result.processed_vacancies,
        updated_matches=rebuild_result.updated_matches,
=======
        vacancy_reset_done=bool(vacancy_reset_summary.get("done")),
        vacancy_reset_skipped=bool(vacancy_reset_summary.get("skipped")),
        tg_raw_messages=int(vacancy_reset_summary.get("tg_raw_messages") or 0),
        reset_vacancies=int(vacancy_reset_summary.get("reset_vacancies") or 0),
        reset_vacancy_sources=int(vacancy_reset_summary.get("reset_vacancy_sources") or 0),
        reset_matches=int(vacancy_reset_summary.get("reset_matches") or 0),
        telegram_selected_messages=telegram_selected_messages,
        telegram_backfill_channels=telegram_backfill_channels,
        telegram_backfill_saved_messages=telegram_backfill_saved_messages,
        telegram_imported_vacancies=telegram_imported_vacancies,
        closed_vacancies=closed_vacancies,
        hidden_unmapped_vacancies=hidden_unmapped_vacancies,
        hidden_unmapped_specialists=hidden_unmapped_specialists,
        restored_table_specialists=restored_table_specialists,
        stale_matches_removed=stale_matches_removed,
        promoted_inbox_vacancies=promoted_inbox_vacancies,
        processed_vacancies=rebuild_result.processed_vacancies,
        updated_matches=rebuild_result.updated_matches,
        removed_matches=rebuild_result.removed_matches,
        replaced_matches=rebuild_result.replaced_matches,
        matching_rebuild_started=rebuild_result.status == "ok",
>>>>>>> gitlab-backend/master
        own_bench_job_id=own_bench_job_id,
        partner_sync_job_id=partner_sync_job_id,
        errors=errors[:20],
    )


<<<<<<< HEAD
@router.post("/vacancies/reconcile-statuses", response_model=VacancyStatusReconcileResponse)
=======
@router.post("/vacancies/reconcile-statuses", response_model=VacancyStatusReconcileResponse, dependencies=[Depends(require_admin_user)])
>>>>>>> gitlab-backend/master
def reconcile_vacancy_statuses(limit: int = 2000) -> VacancyStatusReconcileResponse:
    engine = get_engine()
    query = text(
        """
        SELECT
          v.id,
          v.status,
<<<<<<< HEAD
          v.original_text,
          s.raw_text,
          s.source_meta
        FROM vacancies v
        LEFT JOIN LATERAL (
          SELECT raw_text, source_meta
          FROM sources s
=======
          v.role,
          v.company,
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
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": max(1, min(limit, 5000))}).mappings().all()
        for row in rows:
            processed_vacancies += 1
            raw_text = row.get("raw_text") or row.get("original_text") or ""
            should_close, close_reason = _looks_closed_vacancy(raw_text, row.get("source_meta"))
            if not should_close:
                continue
            connection.execute(
                text(
                    """
                    UPDATE vacancies
                    SET status = 'closed',
                        close_reason = COALESCE(NULLIF(:close_reason, ''), close_reason),
=======
    hidden_vacancies = 0
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": max(1, min(limit, FULL_REFRESH_IMPORT_LIMIT))}).mappings().all()
        for row in rows:
            processed_vacancies += 1
            if _is_our_funnel_vacancy(
                {
                    "company": row.get("company"),
                    "source_meta": row.get("source_meta"),
                }
            ):
                continue
            raw_text = row.get("raw_text") or row.get("original_text") or ""
            source_url = str(row.get("source_url") or "").strip()
            should_close = not bool(re.search(r"https?://", source_url, flags=re.IGNORECASE))
            close_reason = "invalid_vacancy:no_source_link" if should_close else ""
            if not should_close:
                should_close, close_reason = _looks_closed_vacancy(
                    raw_text,
                    row.get("source_meta"),
                    row.get("raw_entities"),
                    role=row.get("role"),
                    description=row.get("description"),
                )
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
                    UPDATE vacancies
                    SET status = 'hidden',
                        close_reason = COALESCE(NULLIF(CAST(:close_reason AS text), ''), close_reason),
>>>>>>> gitlab-backend/master
                        closed_at = COALESCE(closed_at, NOW()),
                        updated_at = NOW()
                    WHERE id = CAST(:vacancy_id AS uuid)
                    """
                ),
                {"vacancy_id": str(row["id"]), "close_reason": close_reason},
            )
<<<<<<< HEAD
            closed_vacancies += 1
=======
            hidden = max(0, int(result.rowcount or 0))
            hidden_vacancies += hidden
            closed_vacancies += hidden
>>>>>>> gitlab-backend/master

    write_audit_event(
        engine,
        event_type="vacancies.reconcile_statuses",
        entity_type="system",
<<<<<<< HEAD
        payload={"processed_vacancies": processed_vacancies, "closed_vacancies": closed_vacancies},
=======
        payload={
            "processed_vacancies": processed_vacancies,
            "closed_vacancies": closed_vacancies,
            "hidden_vacancies": hidden_vacancies,
            "vacancy_ttl_business_days": VACANCY_TTL_BUSINESS_DAYS,
        },
>>>>>>> gitlab-backend/master
    )
    return VacancyStatusReconcileResponse(
        status="ok",
        processed_vacancies=processed_vacancies,
        closed_vacancies=closed_vacancies,
<<<<<<< HEAD
    )


@router.post("/exports/save-csv", response_model=ExportSaveResponse)
=======
        deleted_vacancies=0,
    )


@router.post("/exports/save-csv", response_model=ExportSaveResponse, dependencies=[Depends(require_admin_user)])
>>>>>>> gitlab-backend/master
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
<<<<<<< HEAD
=======


def _safe_xlsx_filename(value: str) -> str:
    raw = str(value or "").strip() or "autohunt_export.xlsx"
    safe = re.sub(r"[^A-Za-z0-9._-]+", "_", raw)
    if not safe.lower().endswith(".xlsx"):
        safe = f"{safe}.xlsx"
    return safe


def _safe_excel_sheet_title(value: object, fallback: str) -> str:
    title = re.sub(r"[\[\]:*?/\\]+", " ", str(value or "").strip() or fallback).strip()
    return (title or fallback)[:31]


def _normalize_export_cell(value: object) -> tuple[str, str]:
    if isinstance(value, dict):
        href = str(value.get("href") or "").strip()
        text_value = value.get("text", value.get("value", href))
        text_value = str(text_value or "").strip()
        return text_value or href or "нет информации в посте", href
    text_value = str(value or "").strip()
    href = text_value if re.match(r"^https?://", text_value, flags=re.IGNORECASE) else ""
    return text_value or "нет информации в посте", href


@router.post("/exports/xlsx", dependencies=[Depends(require_admin_user)])
def download_xlsx_export(payload: ExportXlsxRequest):
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Font, PatternFill
        from openpyxl.utils import get_column_letter
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"xlsx_export_unavailable: {exc}") from exc

    sheets = payload.sheets or [
        {
            "title": "Выгрузка",
            "columns": payload.columns,
            "rows": payload.rows,
        }
    ]
    workbook = Workbook()
    workbook.remove(workbook.active)
    header_fill = PatternFill("solid", fgColor="EDE7FF")
    header_font = Font(bold=True, color="1F2937")
    link_font = Font(color="2563EB", underline="single")

    for index, sheet in enumerate(sheets, start=1):
        if isinstance(sheet, dict):
            title = sheet.get("title")
            columns = list(sheet.get("columns") or [])
            rows = list(sheet.get("rows") or [])
        else:
            title = sheet.title
            columns = list(sheet.columns or [])
            rows = list(sheet.rows or [])
        worksheet = workbook.create_sheet(title=_safe_excel_sheet_title(title, f"Лист {index}"))
        worksheet.freeze_panes = "A2"

        for column_index, column_name in enumerate(columns, start=1):
            cell = worksheet.cell(row=1, column=column_index, value=str(column_name or ""))
            cell.fill = header_fill
            cell.font = header_font
            cell.alignment = Alignment(wrap_text=True, vertical="top")

        for row_index, row in enumerate(rows, start=2):
            for column_index, raw_value in enumerate(list(row), start=1):
                text_value, href = _normalize_export_cell(raw_value)
                cell = worksheet.cell(row=row_index, column=column_index, value=text_value)
                cell.alignment = Alignment(wrap_text=True, vertical="top")
                if href:
                    cell.hyperlink = href
                    cell.font = link_font

        max_columns = max(len(columns), *(len(row) for row in rows), 1)
        for column_index in range(1, max_columns + 1):
            values = [
                str(worksheet.cell(row=row_index, column=column_index).value or "")
                for row_index in range(1, min(worksheet.max_row, 80) + 1)
            ]
            worksheet.column_dimensions[get_column_letter(column_index)].width = min(
                60,
                max(12, max((len(value) for value in values), default=12) + 2),
            )

    output = BytesIO()
    workbook.save(output)
    output.seek(0)
    return StreamingResponse(
        output,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{_safe_xlsx_filename(payload.filename)}"'},
    )
>>>>>>> gitlab-backend/master
