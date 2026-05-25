from __future__ import annotations

import asyncio
import csv
import json
from pathlib import Path
import re
import uuid

from fastapi import APIRouter, HTTPException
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
from app.services.telethon_proxy import get_telethon_proxy
from app.services.telegram_http import telegram_get
from app.use_cases import imports as import_use_cases
from app.use_cases import matching as matching_use_cases
from app.use_cases.dev_seed import seed_demo_data
from app.use_cases.jobs import enqueue_own_bench_sync, enqueue_partner_companies_sync, get_job_counts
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
    "closed",
    "on hold",
    "на стопе",
    "неактуально",
    "в архиве",
)


def _normalize_vacancy_text(value: object) -> str:
    repaired = _repair_text_value(value)
    base = repaired or str(value or "").strip()
    return base.lower()


def _looks_closed_vacancy(raw_text: object, source_meta: object) -> tuple[bool, str]:
    normalized = _normalize_vacancy_text(raw_text)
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
    client = TelegramClient(
        settings.tg_session_name,
        settings.tg_api_id,
        settings.tg_api_hash,
        proxy=get_telethon_proxy(),
    )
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
                response = telegram_get(
                    "getChat",
                    bot_token,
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
    query = text(
        """
        SELECT
          (SELECT COUNT(*) FROM vacancies) AS vacancies,
          (SELECT COUNT(*) FROM specialists) AS specialists,
          (SELECT COUNT(*) FROM matches) AS matches,
          (SELECT COUNT(*) FROM sources) AS sources
        """
    )
    with engine.begin() as connection:
        row = connection.execute(query).mappings().first()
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
        """
    )
    with engine.begin() as connection:
        result = connection.execute(query)
    return int(result.rowcount or 0)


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

    write_audit_event(
        engine,
        event_type="matching.rebuild",
        entity_type="system",
        payload={"processed_vacancies": processed_vacancies, "updated_matches": updated_matches},
    )
    return MatchingRebuildResponse(status="ok", processed_vacancies=processed_vacancies, updated_matches=updated_matches)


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
        recent_imports=list_recent_imports(engine, limit=10),
        recent_sources=list_recent_sources(engine, limit=10),
    )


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
    write_audit_event(
        engine,
        event_type="partner_sync.enqueued",
        entity_type="job",
        entity_id=job.id,
        payload={"source_url": source_url, "source_urls_count": len(source_urls)},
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
    resolved_payload = asyncio.run(_resolve_telegram_channel_payload(payload))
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
          raw.attachment_path,
          raw.attachment_type,
          ch.source_kind
        FROM tg_messages_raw raw
        JOIN channels ch ON ch.telegram_id = raw.channel_id
        WHERE ch.is_active = TRUE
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

    imported_vacancies = 0
    skipped = 0
    hidden = 0
    errors: list[str] = []
    entity_refs: list[ImportEntityRef] = []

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
def rebuild_matching(limit: int = 200) -> MatchingRebuildResponse:
    engine = get_engine()
    return _rebuild_matching_now(engine, limit=limit)


@router.post("/refresh/full", response_model=FullRefreshResponse)
def refresh_full(limit: int = 500) -> FullRefreshResponse:
    engine = get_engine()
    errors: list[str] = []
    own_bench_job_id: str | None = None
    partner_sync_job_id: str | None = None
    telegram_selected_messages = 0
    telegram_imported_vacancies = 0
    closed_vacancies = 0

    try:
        telegram_result = import_telegram_vacancies(limit=min(max(1, limit), 1000))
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
            "errors": errors[:20],
        },
    )
    return FullRefreshResponse(
        status="ok" if not errors else "partial",
        telegram_selected_messages=telegram_selected_messages,
        telegram_imported_vacancies=telegram_imported_vacancies,
        closed_vacancies=closed_vacancies,
        stale_matches_removed=stale_matches_removed,
        processed_vacancies=rebuild_result.processed_vacancies,
        updated_matches=rebuild_result.updated_matches,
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
          v.original_text,
          s.raw_text,
          s.source_meta
        FROM vacancies v
        LEFT JOIN LATERAL (
          SELECT raw_text, source_meta
          FROM sources s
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
                        closed_at = COALESCE(closed_at, NOW()),
                        updated_at = NOW()
                    WHERE id = CAST(:vacancy_id AS uuid)
                    """
                ),
                {"vacancy_id": str(row["id"]), "close_reason": close_reason},
            )
            closed_vacancies += 1

    write_audit_event(
        engine,
        event_type="vacancies.reconcile_statuses",
        entity_type="system",
        payload={"processed_vacancies": processed_vacancies, "closed_vacancies": closed_vacancies},
    )
    return VacancyStatusReconcileResponse(
        status="ok",
        processed_vacancies=processed_vacancies,
        closed_vacancies=closed_vacancies,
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
