from __future__ import annotations

import json
import logging
import math
import os
<<<<<<< HEAD
import time
import uuid
=======
import re
import time
import uuid
from contextlib import contextmanager
>>>>>>> gitlab-backend/master
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import requests
from sqlalchemy import text

from app.bots import views
from app.db.repo import Repo
from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
<<<<<<< HEAD
=======
from app.integrations.mcp_source_fetcher.url_router import classify_url
>>>>>>> gitlab-backend/master
from app.llm.ollama_client import OllamaClient
from app.services.app_settings import (
    DIGEST_DELIVERY_ENABLED_KEY,
    DIGEST_JOB_ENABLED_KEY,
    DIGEST_SCHEDULE_HOUR_KEY,
    DIGEST_SCHEDULE_MINUTE_KEY,
<<<<<<< HEAD
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    PARTNER_COMPANIES_SOURCE_URL_KEY,
    PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    get_effective_setting,
=======
    OWN_BENCH_DEFAULT_URL,
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    get_effective_setting,
    get_effective_partner_companies_source_url,
>>>>>>> gitlab-backend/master
    get_json_list_setting,
    get_setting,
    set_json_list_setting,
)
from app.services.partner_companies import (
    extract_partner_company_counts_from_sheet,
    extract_partner_company_sources_from_sheet,
<<<<<<< HEAD
    upsert_partner_company_mentions,
)
=======
    resolve_known_bench_partner_name_by_url,
    upsert_partner_company_mentions,
)
from app.services.partner_registry_defaults import (
    DEFAULT_PARTNER_BENCH_SOURCE_URLS,
    LEGACY_PARTNER_COMPANIES_REGISTRY_URLS,
    PARTNER_COMPANIES_REGISTRY_CURRENT_URL,
)
from app.utils.telegram_proxy import get_telegram_requests_proxies
>>>>>>> gitlab-backend/master
from app.use_cases import digest as digest_use_cases
from app.use_cases import imports as import_use_cases
from app.use_cases import own_bench as own_bench_use_cases

log = logging.getLogger(__name__)
MSK = ZoneInfo("Europe/Moscow")
_JOB_KINDS = {
    "import_text",
    "import_url",
    "import_file",
    "telegram_ingest",
    "own_bench_sync",
    "partner_companies_sync",
<<<<<<< HEAD
    "digest",
}
=======
    "telegram_vacancy_load",
    "matching_rebuild",
    "vacancy_match",
    "full_refresh",
    "digest",
    "morning_health_notify",
}
_RECURRING_JOB_KINDS = {
    "full_refresh",
    "own_bench_sync",
    "partner_companies_sync",
    "digest",
    "morning_health_notify",
}
_OBSOLETE_QUEUED_JOB_KINDS = {
    *_RECURRING_JOB_KINDS,
    "telegram_ingest",
    "telegram_vacancy_load",
}


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        return default


@contextmanager
def _source_fetcher_limits(*, max_items: int | None = None, max_bytes: int | None = None):
    previous_items = os.environ.get("SOURCE_FETCHER_MAX_ITEMS")
    previous_bytes = os.environ.get("SOURCE_FETCHER_MAX_BYTES")
    try:
        if max_items is not None:
            current_items = int(previous_items or "0")
            os.environ["SOURCE_FETCHER_MAX_ITEMS"] = str(max(current_items, int(max_items)))
        if max_bytes is not None:
            current_bytes = int(previous_bytes or "0")
            os.environ["SOURCE_FETCHER_MAX_BYTES"] = str(max(current_bytes, int(max_bytes)))
        yield
    finally:
        if previous_items is None:
            os.environ.pop("SOURCE_FETCHER_MAX_ITEMS", None)
        else:
            os.environ["SOURCE_FETCHER_MAX_ITEMS"] = previous_items
        if previous_bytes is None:
            os.environ.pop("SOURCE_FETCHER_MAX_BYTES", None)
        else:
            os.environ["SOURCE_FETCHER_MAX_BYTES"] = previous_bytes
>>>>>>> gitlab-backend/master


@dataclass
class JobRecord:
    id: str
    kind: str
    status: str
    payload: dict[str, Any]
    result: dict[str, Any]
    error: str | None
    dedupe_key: str | None
    attempts: int
    max_attempts: int
    available_at: datetime
    scheduled_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    updated_at: datetime


def ensure_jobs_table(engine) -> None:
    ddl = [
        """
        CREATE TABLE IF NOT EXISTS jobs (
          id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
          kind VARCHAR(64) NOT NULL,
          status VARCHAR(20) NOT NULL DEFAULT 'queued',
          payload JSONB NOT NULL DEFAULT '{}'::jsonb,
          result JSONB NOT NULL DEFAULT '{}'::jsonb,
          error TEXT,
          dedupe_key VARCHAR(255),
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 3,
          available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          scheduled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          started_at TIMESTAMPTZ,
          finished_at TIMESTAMPTZ,
          locked_by VARCHAR(128),
          locked_at TIMESTAMPTZ,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_jobs_status_available ON jobs(status, available_at)",
        "CREATE INDEX IF NOT EXISTS idx_jobs_kind_created ON jobs(kind, created_at DESC)",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_dedupe_key ON jobs(dedupe_key) WHERE dedupe_key IS NOT NULL",
    ]
    with engine.begin() as connection:
        for query in ddl:
            connection.execute(text(query))


def _normalize_payload(payload: dict[str, Any] | None) -> str:
    return json.dumps(payload or {}, ensure_ascii=False)


<<<<<<< HEAD
=======
def _normalize_source_url_key(value: Any) -> str:
    normalized = str(value or "").strip()
    if not normalized:
        return ""
    normalized = re.sub(r"[?#].*$", "", normalized)
    normalized = re.sub(r"/+$", "", normalized)
    return normalized.lower()


def _is_supported_partner_bench_source_url(value: Any, *, registry_url: str = "") -> bool:
    source_url = str(value or "").strip()
    if not source_url:
        return False
    registry_urls = {
        _normalize_source_url_key(registry_url),
        _normalize_source_url_key(PARTNER_COMPANIES_REGISTRY_CURRENT_URL),
        *(_normalize_source_url_key(item) for item in LEGACY_PARTNER_COMPANIES_REGISTRY_URLS),
    }
    if _normalize_source_url_key(source_url) in registry_urls:
        return False
    return classify_url(source_url) in {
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


>>>>>>> gitlab-backend/master
def _row_to_job(row) -> JobRecord:
    payload = row.get("payload") or {}
    result = row.get("result") or {}
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            payload = {}
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except Exception:
            result = {}
    return JobRecord(
        id=str(row["id"]),
        kind=str(row["kind"]),
        status=str(row["status"]),
        payload=dict(payload or {}),
        result=dict(result or {}),
        error=(str(row["error"]) if row.get("error") else None),
        dedupe_key=(str(row["dedupe_key"]) if row.get("dedupe_key") else None),
        attempts=int(row.get("attempts") or 0),
        max_attempts=int(row.get("max_attempts") or 0),
        available_at=row["available_at"],
        scheduled_at=row["scheduled_at"],
        started_at=row.get("started_at"),
        finished_at=row.get("finished_at"),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def enqueue_job(
    engine,
    *,
    kind: str,
    payload: dict[str, Any] | None = None,
    dedupe_key: str | None = None,
    max_attempts: int = 3,
    available_at: datetime | None = None,
<<<<<<< HEAD
=======
    requeue_terminal: bool = False,
>>>>>>> gitlab-backend/master
) -> JobRecord:
    ensure_jobs_table(engine)
    if kind not in _JOB_KINDS:
        raise ValueError(f"Unsupported job kind: {kind}")
    available = available_at or datetime.now(timezone.utc)
    with engine.begin() as connection:
        if dedupe_key:
            existing = connection.execute(
                text(
                    """
                    SELECT *
                    FROM jobs
                    WHERE dedupe_key = :dedupe_key
                    LIMIT 1
                    """
                ),
                {"dedupe_key": dedupe_key},
            ).mappings().first()
            if existing:
<<<<<<< HEAD
=======
                if requeue_terminal and str(existing.get("status") or "") in {"completed", "failed"}:
                    requeued = connection.execute(
                        text(
                            """
                            UPDATE jobs
                            SET status = 'queued',
                                payload = CAST(:payload AS jsonb),
                                result = '{}'::jsonb,
                                error = NULL,
                                attempts = 0,
                                available_at = :available_at,
                                scheduled_at = :scheduled_at,
                                started_at = NULL,
                                finished_at = NULL,
                                locked_by = NULL,
                                locked_at = NULL,
                                updated_at = NOW()
                            WHERE id = :id
                              AND status IN ('completed', 'failed')
                            RETURNING *
                            """
                        ),
                        {
                            "id": existing["id"],
                            "payload": _normalize_payload(payload),
                            "available_at": available,
                            "scheduled_at": available,
                        },
                    ).mappings().first()
                    if requeued:
                        return _row_to_job(requeued)
>>>>>>> gitlab-backend/master
                return _row_to_job(existing)
        row = connection.execute(
            text(
                """
                INSERT INTO jobs(kind, status, payload, result, dedupe_key, attempts, max_attempts, available_at, scheduled_at, created_at, updated_at)
                VALUES (:kind, 'queued', CAST(:payload AS jsonb), '{}'::jsonb, :dedupe_key, 0, :max_attempts, :available_at, :scheduled_at, NOW(), NOW())
                RETURNING *
                """
            ),
            {
                "kind": kind,
                "payload": _normalize_payload(payload),
                "dedupe_key": dedupe_key,
                "max_attempts": max_attempts,
                "available_at": available,
                "scheduled_at": available,
            },
        ).mappings().first()
    return _row_to_job(row)


def get_job(engine, job_id: str) -> JobRecord | None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        row = connection.execute(text("SELECT * FROM jobs WHERE id = CAST(:job_id AS uuid)"), {"job_id": job_id}).mappings().first()
    return _row_to_job(row) if row else None


def list_jobs(engine, *, kind: str | None = None, status: str | None = None, limit: int = 50) -> list[JobRecord]:
    ensure_jobs_table(engine)
    query = text(
        """
        SELECT *
        FROM jobs
        WHERE (:kind IS NULL OR kind = :kind)
          AND (:status IS NULL OR status = :status)
        ORDER BY created_at DESC
        LIMIT :limit
        """
    )
    params = {"kind": kind, "status": status, "limit": limit}
    with engine.begin() as connection:
        rows = connection.execute(query, params).mappings().all()
    return [_row_to_job(row) for row in rows]


def retry_job(engine, job_id: str) -> JobRecord | None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'queued',
                    error = NULL,
                    started_at = NULL,
                    finished_at = NULL,
                    locked_by = NULL,
                    locked_at = NULL,
                    available_at = NOW(),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                RETURNING *
                """
            ),
            {"job_id": job_id},
        ).mappings().first()
    return _row_to_job(row) if row else None


def get_job_counts(engine) -> dict[str, int]:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        rows = connection.execute(
            text(
                """
                SELECT status, COUNT(*) AS cnt
                FROM jobs
                GROUP BY status
                """
            )
        ).mappings().all()
    counts = {"queued": 0, "processing": 0, "completed": 0, "failed": 0}
    for row in rows:
        counts[str(row["status"])] = int(row["cnt"] or 0)
    return counts


def claim_next_job(engine, *, worker_id: str) -> JobRecord | None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                WITH next_job AS (
                  SELECT id
                  FROM jobs
                  WHERE status = 'queued'
                    AND available_at <= NOW()
<<<<<<< HEAD
                  ORDER BY available_at ASC, created_at ASC
=======
                  ORDER BY
                    CASE kind
                      WHEN 'full_refresh' THEN 0
                      WHEN 'telegram_ingest' THEN 1
                      WHEN 'telegram_vacancy_load' THEN 2
                      WHEN 'matching_rebuild' THEN 2
                      WHEN 'vacancy_match' THEN 1
                      WHEN 'partner_companies_sync' THEN 3
                      WHEN 'own_bench_sync' THEN 4
                      WHEN 'digest' THEN 5
                      ELSE 9
                    END,
                    CASE WHEN kind IN ('full_refresh', 'digest') THEN created_at END DESC,
                    available_at ASC,
                    created_at ASC
>>>>>>> gitlab-backend/master
                  FOR UPDATE SKIP LOCKED
                  LIMIT 1
                )
                UPDATE jobs j
                SET status = 'processing',
                    started_at = NOW(),
                    locked_by = :worker_id,
                    locked_at = NOW(),
                    updated_at = NOW()
                FROM next_job
                WHERE j.id = next_job.id
                RETURNING j.*
                """
            ),
            {"worker_id": worker_id},
        ).mappings().first()
    return _row_to_job(row) if row else None


<<<<<<< HEAD
=======
def sweep_stale_jobs(engine) -> dict[str, int]:
    ensure_jobs_table(engine)
    processing_timeout_minutes = max(10, _env_int("JOB_PROCESSING_TIMEOUT_MINUTES", 90))
    full_refresh_timeout_minutes = max(processing_timeout_minutes, _env_int("FULL_REFRESH_JOB_TIMEOUT_MINUTES", 240))
    telegram_timeout_minutes = max(10, _env_int("TELEGRAM_INGEST_JOB_TIMEOUT_MINUTES", 45))
    partner_timeout_minutes = max(10, _env_int("PARTNER_SYNC_JOB_TIMEOUT_MINUTES", 60))
    own_bench_timeout_minutes = max(10, _env_int("OWN_BENCH_SYNC_JOB_TIMEOUT_MINUTES", 60))
    queued_max_age_hours = max(1, _env_int("JOB_QUEUED_MAX_AGE_HOURS", 24))
    with engine.begin() as connection:
        stale_processing = connection.execute(
            text(
                """
                WITH stale AS (
                  SELECT id, attempts, max_attempts
                  FROM jobs
                  WHERE status = 'processing'
                    AND COALESCE(locked_at, started_at, updated_at, created_at)
                      < NOW() - (
                        CASE kind
                          WHEN 'full_refresh' THEN :full_refresh_timeout_minutes
                          WHEN 'telegram_ingest' THEN :telegram_timeout_minutes
                          WHEN 'telegram_vacancy_load' THEN :telegram_timeout_minutes
                          WHEN 'matching_rebuild' THEN :full_refresh_timeout_minutes
                          WHEN 'partner_companies_sync' THEN :partner_timeout_minutes
                          WHEN 'own_bench_sync' THEN :own_bench_timeout_minutes
                          ELSE :timeout_minutes
                        END || ' minutes'
                      )::interval
                  FOR UPDATE SKIP LOCKED
                ),
                updated AS (
                  UPDATE jobs j
                  SET attempts = stale.attempts + 1,
                      status = CASE WHEN stale.attempts + 1 < stale.max_attempts THEN 'queued' ELSE 'failed' END,
                      error = CASE
                        WHEN stale.attempts + 1 < stale.max_attempts
                          THEN 'stale_processing_requeued'
                        ELSE 'stale_processing_failed'
                      END,
                      available_at = CASE
                        WHEN stale.attempts + 1 < stale.max_attempts THEN NOW()
                        ELSE j.available_at
                      END,
                      started_at = NULL,
                      finished_at = CASE
                        WHEN stale.attempts + 1 < stale.max_attempts THEN NULL
                        ELSE NOW()
                      END,
                      locked_by = NULL,
                      locked_at = NULL,
                      updated_at = NOW()
                  FROM stale
                  WHERE j.id = stale.id
                  RETURNING j.id
                )
                SELECT COUNT(*) AS cnt FROM updated
                """
            ),
            {
                "timeout_minutes": processing_timeout_minutes,
                "full_refresh_timeout_minutes": full_refresh_timeout_minutes,
                "telegram_timeout_minutes": telegram_timeout_minutes,
                "partner_timeout_minutes": partner_timeout_minutes,
                "own_bench_timeout_minutes": own_bench_timeout_minutes,
            },
        ).scalar_one()
        obsolete_queued = connection.execute(
            text(
                """
                WITH obsolete AS (
                  SELECT id
                  FROM jobs
                  WHERE status = 'queued'
                    AND kind = ANY(CAST(:kinds AS varchar[]))
                    AND created_at < NOW() - (:max_age_hours || ' hours')::interval
                  FOR UPDATE SKIP LOCKED
                ),
                updated AS (
                  UPDATE jobs j
                  SET status = 'failed',
                      error = 'obsolete_queued_job_expired',
                      finished_at = NOW(),
                      locked_by = NULL,
                      locked_at = NULL,
                      updated_at = NOW()
                  FROM obsolete
                  WHERE j.id = obsolete.id
                  RETURNING j.id
                )
                SELECT COUNT(*) AS cnt FROM updated
                """
            ),
            {"kinds": sorted(_OBSOLETE_QUEUED_JOB_KINDS), "max_age_hours": queued_max_age_hours},
        ).scalar_one()
    return {
        "stale_processing": int(stale_processing or 0),
        "obsolete_queued": int(obsolete_queued or 0),
    }


def update_job_result_partial(engine, job_id: str, result_patch: dict[str, Any]) -> None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET result = COALESCE(result, '{}'::jsonb) || CAST(:patch AS jsonb),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id, "patch": _normalize_payload(result_patch)},
        )


>>>>>>> gitlab-backend/master
def complete_job(engine, job_id: str, result: dict[str, Any]) -> None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'completed',
                    result = CAST(:result AS jsonb),
                    error = NULL,
                    finished_at = NOW(),
<<<<<<< HEAD
=======
                    locked_by = NULL,
                    locked_at = NULL,
>>>>>>> gitlab-backend/master
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id, "result": _normalize_payload(result)},
        )


def fail_job(engine, job_id: str, *, error: str, retryable: bool = True) -> None:
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        row = connection.execute(
            text("SELECT attempts, max_attempts FROM jobs WHERE id = CAST(:job_id AS uuid)"),
            {"job_id": job_id},
        ).mappings().first()
        if not row:
            return
        attempts = int(row["attempts"] or 0) + 1
        max_attempts = int(row["max_attempts"] or 0)
        should_retry = retryable and attempts < max_attempts
        backoff_seconds = min(300, int(math.pow(2, max(0, attempts - 1)) * 30))
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = :status,
                    attempts = :attempts,
                    error = :error,
                    available_at = CASE WHEN :retry = TRUE THEN NOW() + (:backoff || ' seconds')::interval ELSE available_at END,
                    finished_at = CASE WHEN :retry = TRUE THEN NULL ELSE NOW() END,
                    locked_by = NULL,
                    locked_at = NULL,
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {
                "job_id": job_id,
                "status": "queued" if should_retry else "failed",
                "attempts": attempts,
                "error": error[:4000],
                "retry": should_retry,
                "backoff": backoff_seconds,
            },
        )


<<<<<<< HEAD
=======
def run_job_once(
    engine,
    job_id: str,
    *,
    repo: Repo,
    ollama: OllamaClient,
    source_fetcher: MCPSourceFetcherClient | None = None,
    worker_id: str = "api-background",
) -> JobRecord | None:
    """Execute a specific queued job once using the same locking rules as the worker."""
    ensure_jobs_table(engine)
    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                WITH target_job AS (
                  SELECT id
                  FROM jobs
                  WHERE id = CAST(:job_id AS uuid)
                    AND status = 'queued'
                    AND available_at <= NOW()
                  FOR UPDATE SKIP LOCKED
                  LIMIT 1
                )
                UPDATE jobs j
                SET status = 'processing',
                    started_at = NOW(),
                    locked_by = :worker_id,
                    locked_at = NOW(),
                    updated_at = NOW()
                FROM target_job
                WHERE j.id = target_job.id
                RETURNING j.*
                """
            ),
            {"job_id": job_id, "worker_id": worker_id},
        ).mappings().first()
    if not row:
        return get_job(engine, job_id)
    job = _row_to_job(row)
    try:
        result = execute_job(engine, job, repo=repo, ollama=ollama, source_fetcher=source_fetcher)
        complete_job(engine, job.id, result)
        log.info("Background job completed id=%s kind=%s", job.id, job.kind)
    except Exception as exc:
        log.exception("Background job failed id=%s kind=%s", job.id, job.kind)
        fail_job(engine, job.id, error=f"{type(exc).__name__}: {exc}", retryable=False)
    return get_job(engine, job_id)


>>>>>>> gitlab-backend/master
def _telegram_send_html(token: str, chat_id: int, html_text: str) -> None:
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    response = requests.post(
        url,
        json={
            "chat_id": chat_id,
            "text": html_text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
<<<<<<< HEAD
=======
        proxies=get_telegram_requests_proxies(),
>>>>>>> gitlab-backend/master
        timeout=30,
    )
    if response.status_code >= 400:
        raise RuntimeError(f"Telegram send failed HTTP {response.status_code}: {response.text[:300]}")


def _job_result_from_summary(summary: import_use_cases.ImportSummary) -> dict[str, Any]:
    return {
        "vacancies": summary.vacancies,
        "specialists": summary.specialists,
        "skipped": summary.skipped,
        "hidden": summary.hidden,
        "errors": list(summary.errors),
        "entity_refs": list(summary.entity_refs),
<<<<<<< HEAD
=======
        "new_vacancy_notifications": len(summary.new_vacancy_notifications),
>>>>>>> gitlab-backend/master
    }


def _file_payload_path(job_id: str, filename: str) -> Path:
    safe_name = "".join(ch if ch.isalnum() or ch in ("-", "_", ".") else "_" for ch in filename)[:120] or "upload.bin"
    root = Path("storage") / "jobs"
    root.mkdir(parents=True, exist_ok=True)
    return root / f"{job_id}_{safe_name}"


def persist_import_upload(job_id: str, *, filename: str, data: bytes) -> str:
    path = _file_payload_path(job_id, filename)
    path.write_bytes(data)
    return str(path)


def _cleanup_import_upload(file_path: str | None) -> None:
    raw = str(file_path or "").strip()
    if not raw:
        return
    try:
        Path(raw).unlink(missing_ok=True)
    except Exception:
        log.warning("Failed to remove import upload file_path=%s", raw, exc_info=True)


<<<<<<< HEAD
def enqueue_text_import(engine, *, text_value: str, forced_type: str | None = None, bench_origin: str | None = None) -> JobRecord:
    return enqueue_job(
        engine,
        kind="import_text",
        payload={"text": text_value, "forced_type": forced_type, "bench_origin": bench_origin},
=======
def enqueue_text_import(
    engine,
    *,
    text_value: str,
    forced_type: str | None = None,
    bench_origin: str | None = None,
    extra_payload: dict[str, Any] | None = None,
) -> JobRecord:
    payload = {"text": text_value, "forced_type": forced_type, "bench_origin": bench_origin}
    if extra_payload:
        payload.update(extra_payload)
    return enqueue_job(
        engine,
        kind="import_text",
        payload=payload,
>>>>>>> gitlab-backend/master
        max_attempts=2,
    )


def enqueue_url_import(engine, *, url: str, forced_type: str | None = None, bench_origin: str | None = None) -> JobRecord:
    return enqueue_job(
        engine,
        kind="import_url",
        payload={"url": url, "forced_type": forced_type, "bench_origin": bench_origin},
        max_attempts=2,
    )


def enqueue_file_import(engine, *, filename: str, mime_type: str, data: bytes, forced_type: str | None = None, bench_origin: str | None = None) -> JobRecord:
    job = enqueue_job(
        engine,
        kind="import_file",
        payload={"filename": filename, "mime_type": mime_type, "forced_type": forced_type, "bench_origin": bench_origin},
        max_attempts=2,
    )
    file_path = persist_import_upload(job.id, filename=filename, data=data)
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET payload = CAST(:payload AS jsonb),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {
                "job_id": job.id,
                "payload": _normalize_payload(
                    {"filename": filename, "mime_type": mime_type, "forced_type": forced_type, "bench_origin": bench_origin, "file_path": file_path}
                ),
            },
        )
    refreshed = get_job(engine, job.id)
    return refreshed or job


def enqueue_telegram_ingest(
    engine,
    *,
    payload: dict[str, Any],
    dedupe_key: str | None = None,
<<<<<<< HEAD
=======
    requeue_terminal: bool = False,
>>>>>>> gitlab-backend/master
) -> JobRecord:
    return enqueue_job(
        engine,
        kind="telegram_ingest",
        payload=payload,
        dedupe_key=dedupe_key,
        max_attempts=2,
<<<<<<< HEAD
=======
        requeue_terminal=requeue_terminal,
>>>>>>> gitlab-backend/master
    )


def enqueue_own_bench_sync(engine, *, source_url: str, dedupe_key: str | None = None, reason: str = "scheduler") -> JobRecord:
    return enqueue_job(
        engine,
        kind="own_bench_sync",
        payload={"source_url": source_url, "reason": reason},
        dedupe_key=dedupe_key,
        max_attempts=3,
    )


def enqueue_partner_companies_sync(
    engine,
    *,
    source_url: str,
    source_urls: list[str] | None = None,
    dedupe_key: str | None = None,
    reason: str = "scheduler",
) -> JobRecord:
    return enqueue_job(
        engine,
        kind="partner_companies_sync",
        payload={"source_url": source_url, "source_urls": list(source_urls or []), "reason": reason},
        dedupe_key=dedupe_key,
        max_attempts=3,
    )


<<<<<<< HEAD
=======
def enqueue_vacancy_match(
    engine,
    *,
    vacancy_id: str,
    limit: int = 20,
    dedupe_key: str | None = None,
) -> JobRecord:
    effective_dedupe = dedupe_key or f"vacancy_match:{str(vacancy_id or '').strip()}"
    return enqueue_job(
        engine,
        kind="vacancy_match",
        payload={"vacancy_id": str(vacancy_id or "").strip(), "limit": max(1, min(int(limit), 100))},
        dedupe_key=effective_dedupe,
        max_attempts=2,
        requeue_terminal=True,
    )


>>>>>>> gitlab-backend/master
def enqueue_digest(engine, *, dedupe_key: str | None = None, reason: str = "scheduler", deliver_to_telegram: bool = False) -> JobRecord:
    return enqueue_job(
        engine,
        kind="digest",
        payload={"reason": reason, "deliver_to_telegram": bool(deliver_to_telegram)},
        dedupe_key=dedupe_key,
        max_attempts=2,
    )


<<<<<<< HEAD
=======
def enqueue_morning_health_notify(
    engine,
    *,
    dedupe_key: str | None = None,
    reason: str = "scheduler",
) -> JobRecord:
    return enqueue_job(
        engine,
        kind="morning_health_notify",
        payload={"reason": reason},
        dedupe_key=dedupe_key,
        max_attempts=2,
    )


def enqueue_full_refresh(
    engine,
    *,
    dedupe_key: str | None = None,
    reason: str = "scheduler",
    limit: int = 20000,
    reset_vacancies: bool = True,
) -> JobRecord:
    return enqueue_job(
        engine,
        kind="full_refresh",
        payload={
            "reason": reason,
            "limit": int(limit),
            "reset_vacancies": bool(reset_vacancies),
        },
        dedupe_key=dedupe_key,
        max_attempts=1,
    )


>>>>>>> gitlab-backend/master
def execute_job(engine, job: JobRecord, *, repo: Repo, ollama: OllamaClient, source_fetcher: MCPSourceFetcherClient | None = None) -> dict[str, Any]:
    payload = dict(job.payload or {})
    if job.kind == "import_text":
        summary = import_use_cases.process_text_import(
            job.id,
            engine=engine,
            repo=repo,
            ollama=ollama,
            text=str(payload.get("text") or ""),
            forced_type=(str(payload.get("forced_type")) if payload.get("forced_type") else None),
            bench_origin=(str(payload.get("bench_origin")) if payload.get("bench_origin") else None),
<<<<<<< HEAD
=======
            manual_run=bool(payload.get("manual_run")),
            partner_company=(str(payload.get("partner_company")) if payload.get("partner_company") else None),
            added_by_user_id=(str(payload.get("added_by_user_id")) if payload.get("added_by_user_id") else None),
            added_by_name=(str(payload.get("added_by_name")) if payload.get("added_by_name") else None),
            rate=(int(payload["rate"]) if payload.get("rate") not in (None, "") else None),
>>>>>>> gitlab-backend/master
        )
        return _job_result_from_summary(summary)

    if job.kind == "import_url":
        if source_fetcher is None:
            raise RuntimeError("source_fetcher is required for import_url jobs")
        summary = import_use_cases.process_url_import(
            job.id,
            engine=engine,
            repo=repo,
            ollama=ollama,
            source_fetcher=source_fetcher,
            url=str(payload.get("url") or ""),
            forced_type=(str(payload.get("forced_type")) if payload.get("forced_type") else None),
            bench_origin=(str(payload.get("bench_origin")) if payload.get("bench_origin") else None),
        )
        return _job_result_from_summary(summary)

    if job.kind == "import_file":
        file_path = str(payload.get("file_path") or "").strip()
        if not file_path:
            raise RuntimeError("import_file payload missing file_path")
        try:
            data = Path(file_path).read_bytes()
            summary = import_use_cases.process_file_import(
                job.id,
                engine=engine,
                repo=repo,
                ollama=ollama,
                file_name=str(payload.get("filename") or "upload.bin"),
                mime_type=str(payload.get("mime_type") or "application/octet-stream"),
                data=data,
                forced_type=(str(payload.get("forced_type")) if payload.get("forced_type") else None),
                bench_origin=(str(payload.get("bench_origin")) if payload.get("bench_origin") else None),
            )
        finally:
            _cleanup_import_upload(file_path)
        return _job_result_from_summary(summary)

    if job.kind == "telegram_ingest":
        summary = import_use_cases.process_telegram_import(
            job.id,
            engine=engine,
            repo=repo,
            ollama=ollama,
            source_fetcher=source_fetcher,
            payload=payload,
        )
<<<<<<< HEAD
        return _job_result_from_summary(summary)

    if job.kind == "own_bench_sync":
        if source_fetcher is None:
            raise RuntimeError("source_fetcher is required for own_bench_sync jobs")
        stats = run_own_bench_sync_sync(
            engine,
            ollama,
            source_fetcher,
            source_url=str(payload.get("source_url") or ""),
            reason=str(payload.get("reason") or "job"),
        )
=======
        result = _job_result_from_summary(summary)
        if summary.new_vacancy_notifications:
            from app.services.vacancy_notify import notify_new_vacancies, resolve_vacancy_notify_chat_ids

            result["vacancy_notify"] = notify_new_vacancies(
                summary.new_vacancy_notifications,
                chat_ids=resolve_vacancy_notify_chat_ids(engine),
            )
        return result

    if job.kind == "own_bench_sync":
        reason = str(payload.get("reason") or "job")
        dedupe_key = str(job.dedupe_key or "")
        if reason == "source_url_refresh" or dedupe_key.startswith("own_bench_sync:url:"):
            return {"skipped": True, "reason": "source_url_refresh_disabled"}
        if source_fetcher is None:
            raise RuntimeError("source_fetcher is required for own_bench_sync jobs")
        max_items = int(os.getenv("OWN_BENCH_SOURCE_FETCHER_MAX_ITEMS", "5000") or "5000")
        max_bytes = int(os.getenv("OWN_BENCH_SOURCE_FETCHER_MAX_BYTES", "25000000") or "25000000")
        with _source_fetcher_limits(max_items=max_items, max_bytes=max_bytes):
            stats = run_own_bench_sync_sync(
                engine,
                ollama,
                source_fetcher,
                source_url=str(payload.get("source_url") or ""),
                reason=reason,
            )
>>>>>>> gitlab-backend/master
        return {"stats": stats}

    if job.kind == "partner_companies_sync":
        if source_fetcher is None:
            raise RuntimeError("source_fetcher is required for partner_companies_sync jobs")
<<<<<<< HEAD
        source_url = str(payload.get("source_url") or "").strip()
        extra_source_urls = [str(item or "").strip() for item in (payload.get("source_urls") or []) if str(item or "").strip()]
        counts = extract_partner_company_counts_from_sheet(source_url, source_fetcher)
        extracted_entries = extract_partner_company_sources_from_sheet(source_url, source_fetcher) if source_url else []
        discovered_source_urls = [str(entry.get("source_url") or "").strip() for entry in extracted_entries]
        unique_source_urls: list[str] = []
        seen_urls: set[str] = set()
        for candidate_url in [*discovered_source_urls, *extra_source_urls]:
            normalized_url = str(candidate_url or "").strip()
            if not normalized_url or normalized_url in seen_urls:
                continue
            seen_urls.add(normalized_url)
            unique_source_urls.append(normalized_url)
        if unique_source_urls:
            set_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY, unique_source_urls)
        upsert_partner_company_mentions(engine, counts, source_url=source_url)
        processed_sources: list[str] = []
        imported_specialists = 0
        imported_errors: list[str] = []
        for index, partner_url in enumerate(unique_source_urls, start=1):
            try:
                summary = import_use_cases.process_url_import(
                    f"{job.id}-partner-{index}",
                    engine=engine,
                    repo=repo,
                    ollama=ollama,
                    source_fetcher=source_fetcher,
                    url=partner_url,
                    forced_type="BENCH",
                    bench_origin="partner",
                )
                processed_sources.append(partner_url)
                imported_specialists += int(summary.specialists or 0)
                imported_errors.extend(summary.errors)
            except Exception as exc:
                imported_errors.append(f"{partner_url}: {type(exc).__name__}: {exc}")
=======
        max_items = int(os.getenv("PARTNER_BENCH_SOURCE_FETCHER_MAX_ITEMS", "1000") or "1000")
        max_bytes = int(os.getenv("PARTNER_BENCH_SOURCE_FETCHER_MAX_BYTES", "25000000") or "25000000")
        with _source_fetcher_limits(max_items=max_items, max_bytes=max_bytes):
            source_url = str(payload.get("source_url") or "").strip()
            extra_source_urls = [str(item or "").strip() for item in (payload.get("source_urls") or []) if str(item or "").strip()]
            counts = extract_partner_company_counts_from_sheet(source_url, source_fetcher)
            extracted_entries = extract_partner_company_sources_from_sheet(source_url, source_fetcher) if source_url else []
            partner_name_by_url = {
                _normalize_source_url_key(entry.get("source_url")): str(entry.get("name") or "").strip()
                for entry in extracted_entries
                if str(entry.get("source_url") or "").strip() and str(entry.get("name") or "").strip()
            }
            discovered_source_urls = [str(entry.get("source_url") or "").strip() for entry in extracted_entries]
            candidate_source_urls = (
                discovered_source_urls
                if extracted_entries
                else [*extra_source_urls, *DEFAULT_PARTNER_BENCH_SOURCE_URLS]
            )
            unique_source_urls: list[str] = []
            seen_urls: set[str] = set()
            for candidate_url in candidate_source_urls:
                normalized_url = str(candidate_url or "").strip()
                if (
                    not normalized_url
                    or normalized_url in seen_urls
                    or not _is_supported_partner_bench_source_url(normalized_url, registry_url=source_url)
                ):
                    continue
                seen_urls.add(normalized_url)
                unique_source_urls.append(normalized_url)
            if unique_source_urls:
                set_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY, unique_source_urls)
            upsert_partner_company_mentions(engine, counts, source_url=source_url)
            processed_sources: list[str] = []
            imported_specialists = 0
            imported_errors: list[str] = []
            for index, partner_url in enumerate(unique_source_urls, start=1):
                try:
                    summary = import_use_cases.process_url_import(
                        f"{job.id}-partner-{index}",
                        engine=engine,
                        repo=repo,
                        ollama=ollama,
                        source_fetcher=source_fetcher,
                        url=partner_url,
                        forced_type="BENCH",
                        bench_origin="partner",
                    )
                    partner_name = (
                        partner_name_by_url.get(_normalize_source_url_key(partner_url))
                        or resolve_known_bench_partner_name_by_url(partner_url)
                    )
                    if partner_name:
                        specialist_ids = [
                            str(ref.get("entity_id") or "").strip()
                            for ref in (summary.entity_refs or [])
                            if str(ref.get("entity_type") or "").strip() == "specialist" and str(ref.get("entity_id") or "").strip()
                        ]
                        with engine.begin() as connection:
                            connection.execute(
                                text(
                                    """
                                    UPDATE sources
                                    SET source_meta = COALESCE(source_meta, '{}'::jsonb)
                                      || jsonb_build_object(
                                           'partner_company', CAST(:partner_name AS text),
                                           'partner_name', CAST(:partner_name AS text),
                                           'company_name', CAST(:partner_name AS text),
                                           'partner_source_url', CAST(:partner_url AS text)
                                         )
                                    WHERE entity_type='specialist'
                                      AND LOWER(BTRIM(regexp_replace(regexp_replace(COALESCE(
                                            source_meta->>'partner_source_url',
                                            external_url,
                                            source_meta->>'external_url',
                                            source_meta->>'source_url',
                                            message_url,
                                            ''
                                          ), '[?#].*$', ''), '/+$', '')))
                                        = LOWER(BTRIM(regexp_replace(regexp_replace(CAST(:partner_url AS text), '[?#].*$', ''), '/+$', '')))
                                    """
                                ),
                                {"partner_name": partner_name, "partner_url": partner_url},
                            )
                            for specialist_id in specialist_ids:
                                connection.execute(
                                    text(
                                        """
                                        UPDATE sources
                                        SET source_meta = COALESCE(source_meta, '{}'::jsonb)
                                          || jsonb_build_object(
                                               'partner_company', CAST(:partner_name AS text),
                                               'partner_name', CAST(:partner_name AS text),
                                               'company_name', CAST(:partner_name AS text),
                                               'partner_source_url', CAST(:partner_url AS text)
                                             )
                                        WHERE entity_type='specialist'
                                          AND entity_id = CAST(:specialist_id AS uuid)
                                        """
                                    ),
                                    {
                                        "partner_name": partner_name,
                                        "partner_url": partner_url,
                                        "specialist_id": specialist_id,
                                    },
                                )
                    processed_sources.append(partner_url)
                    imported_specialists += int(summary.specialists or 0)
                    imported_errors.extend(summary.errors)
                except Exception as exc:
                    imported_errors.append(f"{partner_url}: {type(exc).__name__}: {exc}")
>>>>>>> gitlab-backend/master
        return {
            "source_url": source_url,
            "source_urls": unique_source_urls,
            "sources_processed": len(processed_sources),
            "sources_discovered": len(unique_source_urls),
            "companies_synced": len(counts),
            "counts": counts,
            "specialists_imported": imported_specialists,
            "errors": imported_errors[:200],
        }

<<<<<<< HEAD
=======
    if job.kind == "full_refresh":
        from backend.app.api.routes.admin import _run_full_refresh_background

        limit = int(payload.get("limit") or 20000)
        reset_vacancies = bool(payload.get("reset_vacancies", True))
        _run_full_refresh_background(job.id, limit=limit, reset_vacancies=reset_vacancies)
        refreshed = get_job(engine, job.id)
        if refreshed is not None and refreshed.status == "completed":
            return dict(refreshed.result or {})
        if refreshed is not None and refreshed.status == "failed":
            raise RuntimeError(refreshed.error or "full_refresh_failed")
        return {"status": "processing", "full_refresh_job_id": job.id}

    if job.kind == "telegram_vacancy_load":
        from backend.app.api.routes.admin import (
            _newest_telegram_message_age_days,
            _run_telegram_vacancy_load_now,
            _telegram_vacancy_load_blocker,
        )

        limit = int(payload.get("limit") or 20000)
        rebuild_matching = bool(payload.get("rebuild_matching", True))
        result = _run_telegram_vacancy_load_now(engine, limit=limit, rebuild_matching=rebuild_matching)
        blocker = _telegram_vacancy_load_blocker(
            result,
            newest_message_age_days=_newest_telegram_message_age_days(engine),
        )
        if blocker:
            raise RuntimeError(blocker)
        return result

    if job.kind == "matching_rebuild":
        from backend.app.api.routes.admin import _prune_stale_matches, _rebuild_matching_now

        _prune_stale_matches(engine)
        result = _rebuild_matching_now(engine, limit=int(payload.get("limit") or 0))
        return result.model_dump() if hasattr(result, "model_dump") else dict(result)

    if job.kind == "vacancy_match":
        from app.use_cases.entities import run_vacancy_match_progressive

        vacancy_id = str(payload.get("vacancy_id") or "").strip()
        limit = int(payload.get("limit") or 20)
        return run_vacancy_match_progressive(engine, ollama, job.id, vacancy_id, limit=limit)

>>>>>>> gitlab-backend/master
    if job.kind == "digest":
        digest_payload = digest_use_cases.build_daily_digest_payload(engine)
        result: dict[str, Any] = {
            "window_start": digest_payload["window_start"].isoformat(),
            "window_end": digest_payload["window_end"].isoformat(),
            "new_vacancies": len(digest_payload["new_vacancies"]),
            "updated_vacancies": len(digest_payload["updated_vacancies"]),
            "new_specialists": len(digest_payload["new_specialists"]),
            "updated_specialists": len(digest_payload["updated_specialists"]),
        }
        if bool(payload.get("deliver_to_telegram")):
            token = os.getenv("BOT_TOKEN", "").strip()
            chat_ids_raw = os.getenv("DIGEST_CHAT_IDS", "").strip()
            chat_ids = [int(part.strip()) for part in chat_ids_raw.split(",") if part.strip()]
            if token and chat_ids:
                html_text = views.render_digest(**digest_payload)
                delivered = 0
                for chat_id in chat_ids:
                    _telegram_send_html(token, chat_id, html_text)
                    delivered += 1
                result["delivered_chat_ids"] = delivered
        return result

<<<<<<< HEAD
=======
    if job.kind == "morning_health_notify":
        from app.services.vacancy_notify import notify_morning_health, resolve_vacancy_notify_chat_ids

        refresh_row = None
        with engine.begin() as connection:
            refresh_row = connection.execute(
                text(
                    """
                    SELECT status, error, finished_at, result
                    FROM jobs
                    WHERE kind = 'full_refresh'
                      AND COALESCE(payload->>'reason', '') = 'daily_08_msk'
                      AND created_at >= (
                        date_trunc('day', timezone('Europe/Moscow', NOW())) AT TIME ZONE 'Europe/Moscow'
                      )
                    ORDER BY created_at DESC
                    LIMIT 1
                    """
                )
            ).mappings().first()
        refresh_status = str((refresh_row or {}).get("status") or "missing")
        refresh_ok = refresh_status == "completed"
        delivery = notify_morning_health(
            refresh_ok=refresh_ok,
            refresh_status=refresh_status if not refresh_ok else None,
            chat_ids=resolve_vacancy_notify_chat_ids(engine),
        )
        return {
            "refresh_ok": refresh_ok,
            "refresh_status": refresh_status,
            "refresh_error": (refresh_row or {}).get("error"),
            "notify": delivery,
        }

>>>>>>> gitlab-backend/master
    raise RuntimeError(f"Unsupported job kind: {job.kind}")


def run_own_bench_sync_sync(engine, ollama: OllamaClient, source_fetcher: MCPSourceFetcherClient, *, source_url: str, reason: str) -> dict[str, Any]:
    import asyncio

    return asyncio.run(own_bench_use_cases.run_sync(engine, ollama, source_fetcher, source_url=source_url, reason=reason))


<<<<<<< HEAD
def schedule_interval_jobs(engine) -> list[JobRecord]:
    ensure_jobs_table(engine)
    queued: list[JobRecord] = []
    now_utc = datetime.now(timezone.utc)

    own_source_url = str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
=======
def _cancel_queued_own_bench_url_refresh_jobs(engine) -> int:
    with engine.begin() as connection:
        cancelled = connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'failed',
                    error = 'source_url_refresh_disabled',
                    finished_at = NOW(),
                    locked_by = NULL,
                    locked_at = NULL,
                    updated_at = NOW()
                WHERE kind = 'own_bench_sync'
                  AND status IN ('queued', 'processing')
                  AND (
                    COALESCE(dedupe_key, '') LIKE 'own_bench_sync:url:%'
                    OR COALESCE(payload->>'reason', '') = 'source_url_refresh'
                  )
                """
            )
        ).rowcount
    return int(cancelled or 0)


def _env_enabled(name: str, default: str = "true") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def _daily_msk_schedule_key(now_utc: datetime, *, hour: int, minute: int, prefix: str) -> str | None:
    now_msk = now_utc.astimezone(MSK)
    effective_hour = max(0, min(23, int(hour)))
    effective_minute = max(0, min(59, int(minute)))
    scheduled_today = now_msk.replace(hour=effective_hour, minute=effective_minute, second=0, microsecond=0)
    if now_msk < scheduled_today:
        return None
    return f"{prefix}:{scheduled_today.strftime('%Y%m%d%H%M')}"


def schedule_interval_jobs(engine) -> list[JobRecord]:
    ensure_jobs_table(engine)
    sweep_stale_jobs(engine)
    cancelled_url_refresh = _cancel_queued_own_bench_url_refresh_jobs(engine)
    if cancelled_url_refresh:
        log.info("Cancelled queued own-bench URL refresh jobs count=%s", cancelled_url_refresh)
    queued: list[JobRecord] = []
    now_utc = datetime.now(timezone.utc)

    own_source_url = get_effective_setting(
        engine,
        OWN_BENCH_SOURCE_URL_KEY,
        "OWN_BENCH_SOURCE_URL",
        OWN_BENCH_DEFAULT_URL,
    )
>>>>>>> gitlab-backend/master
    own_interval_min = max(5, int(os.getenv("OWN_BENCH_SYNC_INTERVAL_MIN", "240")))
    own_autosync_enabled = os.getenv("OWN_BENCH_AUTOSYNC_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
    if own_source_url and own_autosync_enabled:
        own_bucket = int(now_utc.timestamp() // (own_interval_min * 60))
        queued.append(
            enqueue_own_bench_sync(
                engine,
                source_url=own_source_url,
                dedupe_key=f"own_bench_sync:{own_bucket}",
            )
        )

<<<<<<< HEAD
    partner_source_url = get_effective_setting(
        engine,
        PARTNER_COMPANIES_SOURCE_URL_KEY,
        "PARTNER_COMPANIES_SOURCE_URL",
        PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    )
=======
    partner_source_url = get_effective_partner_companies_source_url(engine)
>>>>>>> gitlab-backend/master
    partner_source_urls = get_json_list_setting(engine, PARTNER_BENCH_SOURCE_URLS_KEY)
    partner_interval_min = max(5, int(os.getenv("PARTNER_COMPANIES_SYNC_INTERVAL_MIN", "720")))
    if partner_source_url:
        partner_bucket = int(now_utc.timestamp() // (partner_interval_min * 60))
        queued.append(
            enqueue_partner_companies_sync(
                engine,
                source_url=partner_source_url,
                source_urls=partner_source_urls,
                dedupe_key=f"partner_companies_sync:{partner_bucket}",
            )
        )

<<<<<<< HEAD
    digest_enabled = get_effective_setting(engine, DIGEST_JOB_ENABLED_KEY, "DIGEST_JOB_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
    if digest_enabled:
        now_msk = now_utc.astimezone(MSK)
        digest_hour = int(get_effective_setting(engine, DIGEST_SCHEDULE_HOUR_KEY, "DIGEST_SCHEDULE_HOUR", "16"))
        digest_minute = int(get_effective_setting(engine, DIGEST_SCHEDULE_MINUTE_KEY, "DIGEST_SCHEDULE_MINUTE", "0"))
        scheduled_today = now_msk.replace(hour=digest_hour, minute=digest_minute, second=0, microsecond=0)
        if now_msk >= scheduled_today:
            digest_key = f"digest:{scheduled_today.strftime('%Y%m%d%H%M')}"
=======
    full_refresh_enabled = _env_enabled("FULL_REFRESH_DAILY_ENABLED", "true")
    if full_refresh_enabled:
        full_refresh_hour = int(os.getenv("FULL_REFRESH_DAILY_HOUR_MSK", "8"))
        full_refresh_minute = int(os.getenv("FULL_REFRESH_DAILY_MINUTE_MSK", "0"))
        full_refresh_key = _daily_msk_schedule_key(
            now_utc,
            hour=full_refresh_hour,
            minute=full_refresh_minute,
            prefix="full_refresh",
        )
        if full_refresh_key:
            queued.append(
                enqueue_full_refresh(
                    engine,
                    dedupe_key=full_refresh_key,
                    reason="daily_08_msk",
                    limit=int(os.getenv("FULL_REFRESH_DAILY_LIMIT", "20000")),
                    reset_vacancies=True,
                )
            )

    digest_enabled = get_effective_setting(engine, DIGEST_JOB_ENABLED_KEY, "DIGEST_JOB_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
    if digest_enabled:
        digest_hour = int(get_effective_setting(engine, DIGEST_SCHEDULE_HOUR_KEY, "DIGEST_SCHEDULE_HOUR", "16"))
        digest_minute = int(get_effective_setting(engine, DIGEST_SCHEDULE_MINUTE_KEY, "DIGEST_SCHEDULE_MINUTE", "0"))
        digest_key = _daily_msk_schedule_key(
            now_utc,
            hour=digest_hour,
            minute=digest_minute,
            prefix="digest",
        )
        if digest_key:
>>>>>>> gitlab-backend/master
            queued.append(
                enqueue_digest(
                    engine,
                    dedupe_key=digest_key,
                    deliver_to_telegram=get_effective_setting(engine, DIGEST_DELIVERY_ENABLED_KEY, "DIGEST_DELIVERY_ENABLED", "false").lower() in {"1", "true", "yes", "on"},
                )
            )

<<<<<<< HEAD
=======
    if _env_enabled("MORNING_HEALTH_NOTIFY_ENABLED", "true"):
        health_hour = int(os.getenv("MORNING_HEALTH_NOTIFY_HOUR_MSK", "9"))
        health_minute = int(os.getenv("MORNING_HEALTH_NOTIFY_MINUTE_MSK", "30"))
        health_key = _daily_msk_schedule_key(
            now_utc,
            hour=health_hour,
            minute=health_minute,
            prefix="morning_health",
        )
        if health_key:
            queued.append(
                enqueue_morning_health_notify(
                    engine,
                    dedupe_key=health_key,
                    reason="daily_0930_msk",
                )
            )

>>>>>>> gitlab-backend/master
    return queued


def worker_loop(
    engine,
    *,
    repo: Repo,
    ollama: OllamaClient,
    source_fetcher: MCPSourceFetcherClient | None = None,
    worker_id: str,
    poll_interval_sec: float = 3.0,
<<<<<<< HEAD
) -> None:
    ensure_jobs_table(engine)
    while True:
        job = claim_next_job(engine, worker_id=worker_id)
        if job is None:
            time.sleep(poll_interval_sec)
=======
    stop_event: Any | None = None,
) -> None:
    ensure_jobs_table(engine)
    last_sweep_at = 0.0
    while True:
        if stop_event is not None and stop_event.is_set():
            return
        current_time = time.monotonic()
        if current_time - last_sweep_at >= 60:
            try:
                swept = sweep_stale_jobs(engine)
                if swept["stale_processing"] or swept["obsolete_queued"]:
                    log.warning("Jobs watchdog swept stale jobs: %s", swept)
            except Exception:
                log.exception("Jobs watchdog sweep failed")
            last_sweep_at = current_time
        job = claim_next_job(engine, worker_id=worker_id)
        if job is None:
            if stop_event is not None:
                stop_event.wait(poll_interval_sec)
            else:
                time.sleep(poll_interval_sec)
>>>>>>> gitlab-backend/master
            continue
        try:
            result = execute_job(engine, job, repo=repo, ollama=ollama, source_fetcher=source_fetcher)
            complete_job(engine, job.id, result)
            log.info("Job completed id=%s kind=%s", job.id, job.kind)
        except Exception as exc:
            log.exception("Job failed id=%s kind=%s", job.id, job.kind)
            fail_job(engine, job.id, error=f"{type(exc).__name__}: {exc}", retryable=True)
