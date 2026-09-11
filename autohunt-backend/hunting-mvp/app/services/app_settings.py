from __future__ import annotations

import json
import os
<<<<<<< HEAD

from sqlalchemy import text


OWN_BENCH_SOURCE_URL_KEY = "own_bench_source_url"
=======
import re
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from sqlalchemy import text

from app.services.partner_registry_defaults import (
    LEGACY_PARTNER_COMPANIES_REGISTRY_URLS,
    PARTNER_COMPANIES_REGISTRY_CURRENT_URL,
)


OWN_BENCH_SOURCE_URL_KEY = "own_bench_source_url"
OWN_BENCH_EDITOR_ID = "7R_zf935E8Nl7k94KhyH0SPegnqahzm72s0qoIz-cKg6ajFELWtLMHl0dw"
OWN_BENCH_PUBLIC_ID = "Az1YZ4V0D1jx2g"
OWN_BENCH_DEFAULT_URL = f"https://disk.360.yandex.ru/edit/d/{OWN_BENCH_EDITOR_ID}?from_public=1"
OWN_BENCH_LEGACY_PUBLIC_URL = f"https://disk.360.yandex.ru/i/{OWN_BENCH_PUBLIC_ID}"
OWN_BENCH_SOURCE_IDS = {
    OWN_BENCH_EDITOR_ID.lower(),
    OWN_BENCH_PUBLIC_ID.lower(),
}
>>>>>>> gitlab-backend/master
OWN_BENCH_SYNC_LAST_SUCCESS_AT_KEY = "own_bench_sync_last_success_at"
OWN_BENCH_SYNC_LAST_ERROR_KEY = "own_bench_sync_last_error"
OWN_BENCH_SYNC_LAST_STATS_KEY = "own_bench_sync_last_stats"
PARTNER_COMPANIES_SOURCE_URL_KEY = "partner_companies_source_url"
PARTNER_BENCH_SOURCE_URLS_KEY = "partner_bench_source_urls"
<<<<<<< HEAD
PARTNER_COMPANIES_REGISTRY_DEFAULT_URL = "https://docs.google.com/spreadsheets/d/1YUh5ZImOB8pW95WsK64wkZVqpecouvx8SnjnQwDtmhk/edit?gid=1517966699#gid=1517966699"
=======
PARTNER_DISPLAY_NAMES_KEY = "partner_display_names"
PARTNER_RATE_MARGIN_PERCENT_KEY = "partner_rate_margin_percent"
PARTNER_COMPANIES_REGISTRY_DEFAULT_URL = PARTNER_COMPANIES_REGISTRY_CURRENT_URL
>>>>>>> gitlab-backend/master
DIGEST_SCHEDULE_HOUR_KEY = "digest_schedule_hour"
DIGEST_SCHEDULE_MINUTE_KEY = "digest_schedule_minute"
DIGEST_JOB_ENABLED_KEY = "digest_job_enabled"
DIGEST_DELIVERY_ENABLED_KEY = "digest_delivery_enabled"
ROLE_DICTIONARY_KEY = "role_dictionary"


def ensure_app_settings_table(engine) -> None:
    q = text(
        """
        CREATE TABLE IF NOT EXISTS app_settings (
          key VARCHAR(128) PRIMARY KEY,
          value TEXT NOT NULL,
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    )
    with engine.begin() as c:
        c.execute(q)


def get_setting(engine, key: str) -> str | None:
    with engine.begin() as c:
        row = c.execute(text("SELECT value FROM app_settings WHERE key = :key"), {"key": key}).scalar_one_or_none()
    return str(row) if row is not None else None


def set_setting(engine, key: str, value: str) -> None:
    with engine.begin() as c:
        c.execute(
            text(
                """
                INSERT INTO app_settings(key, value, updated_at)
                VALUES (:key, :value, NOW())
                ON CONFLICT(key) DO UPDATE
                  SET value = EXCLUDED.value,
                      updated_at = NOW()
                """
            ),
            {"key": key, "value": value},
        )


def get_json_setting(engine, key: str) -> dict:
    raw = get_setting(engine, key)
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except Exception:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def set_json_setting(engine, key: str, value: dict) -> None:
    set_setting(engine, key, json.dumps(value or {}, ensure_ascii=False))


def get_json_list_setting(engine, key: str) -> list[str]:
    raw = get_setting(engine, key)
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except Exception:
        return []
    if not isinstance(parsed, list):
        return []
    out: list[str] = []
    for item in parsed:
        value = str(item or "").strip()
        if value:
            out.append(value)
    return out


def set_json_list_setting(engine, key: str, value: list[str]) -> None:
    cleaned = [str(item).strip() for item in value if str(item or "").strip()]
    set_setting(engine, key, json.dumps(cleaned, ensure_ascii=False))


<<<<<<< HEAD
def get_or_init_setting(engine, key: str, default_value: str) -> str:
=======
def _strip_own_bench_url_query(url: str) -> str:
    parsed = urlparse(str(url or "").strip())
    if not parsed.scheme or not parsed.netloc:
        return str(url or "").strip().rstrip("/")
    return urlunparse(parsed._replace(query="", fragment="")).rstrip("/")


def own_bench_source_id(url: str) -> str:
    parsed = urlparse(str(url or "").strip())
    path = (parsed.path or "").rstrip("/")
    match = re.search(r"/(?:edit/)?d/([^/]+)$", path, flags=re.IGNORECASE)
    if not match:
        match = re.search(r"/i/([^/]+)$", path, flags=re.IGNORECASE)
    if match:
        return str(match.group(1) or "").strip().lower()
    return _strip_own_bench_url_query(url).lower()


def is_known_own_bench_source_url(url: str) -> bool:
    source_id = own_bench_source_id(url)
    if source_id in OWN_BENCH_SOURCE_IDS:
        return True
    normalized = _strip_own_bench_url_query(url).lower()
    return normalized in {
        _strip_own_bench_url_query(OWN_BENCH_DEFAULT_URL).lower(),
        _strip_own_bench_url_query(OWN_BENCH_LEGACY_PUBLIC_URL).lower(),
    }


def canonicalize_own_bench_source_url(url: str) -> str:
    raw = str(url or "").strip()
    if not raw:
        return OWN_BENCH_DEFAULT_URL
    if is_known_own_bench_source_url(raw):
        return OWN_BENCH_DEFAULT_URL
    return raw


def own_bench_source_url_variants(url: str) -> list[str]:
    variants: list[str] = []

    def add(value: str) -> None:
        candidate = str(value or "").strip()
        if candidate and candidate not in variants:
            variants.append(candidate)

    add(url)
    add(_strip_own_bench_url_query(url))
    add(canonicalize_own_bench_source_url(url))
    add(_strip_own_bench_url_query(canonicalize_own_bench_source_url(url)))
    if is_known_own_bench_source_url(url):
        add(OWN_BENCH_DEFAULT_URL)
        add(OWN_BENCH_LEGACY_PUBLIC_URL)
        add(_strip_own_bench_url_query(OWN_BENCH_DEFAULT_URL))
        parsed = urlparse(OWN_BENCH_DEFAULT_URL)
        query = dict(parse_qsl(parsed.query, keep_blank_values=True))
        query.pop("from_public", None)
        add(urlunparse(parsed._replace(query=urlencode(query))).rstrip("?"))
    return variants


def get_or_init_setting(engine, key: str, default_value: str) -> str:
    if key == OWN_BENCH_SOURCE_URL_KEY:
        return get_effective_own_bench_source_url(engine)
>>>>>>> gitlab-backend/master
    ensure_app_settings_table(engine)
    current = get_setting(engine, key)
    if current is not None and str(current).strip():
        return str(current).strip()
    set_setting(engine, key, default_value)
    return default_value


def get_setting_row(engine, key: str) -> dict | None:
    ensure_app_settings_table(engine)
    with engine.begin() as c:
        row = c.execute(
            text("SELECT key, value, updated_at FROM app_settings WHERE key = :key"),
            {"key": key},
        ).mappings().first()
    return dict(row) if row else None


def list_settings(engine, keys: list[str] | None = None) -> list[dict]:
    ensure_app_settings_table(engine)
    with engine.begin() as c:
        if keys:
            rows = c.execute(
                text(
                    """
                    SELECT key, value, updated_at
                    FROM app_settings
                    WHERE key = ANY(:keys)
                    ORDER BY key ASC
                    """
                ),
                {"keys": keys},
            ).mappings().all()
        else:
            rows = c.execute(text("SELECT key, value, updated_at FROM app_settings ORDER BY key ASC")).mappings().all()
    return [dict(row) for row in rows]


def get_effective_setting(engine, key: str, env_name: str, default_value: str) -> str:
<<<<<<< HEAD
=======
    if key == OWN_BENCH_SOURCE_URL_KEY:
        return get_effective_own_bench_source_url(engine)
>>>>>>> gitlab-backend/master
    stored = get_setting(engine, key)
    if stored is not None and str(stored).strip():
        return str(stored).strip()
    env_value = os.getenv(env_name, "").strip()
    return env_value if env_value else default_value
<<<<<<< HEAD
=======


def get_effective_own_bench_source_url(engine) -> str:
    ensure_app_settings_table(engine)
    stored = str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()
    env_value = (os.getenv("OWN_BENCH_SOURCE_URL") or os.getenv("OWN_SPECIALISTS_SOURCE_URL") or "").strip()
    candidate = stored or env_value or OWN_BENCH_DEFAULT_URL
    if is_known_own_bench_source_url(candidate) or not stored:
        canonical = canonicalize_own_bench_source_url(candidate)
        if stored != canonical:
            set_setting(engine, OWN_BENCH_SOURCE_URL_KEY, canonical)
        return canonical
    return candidate


def get_effective_partner_companies_source_url(engine) -> str:
    stored = str(get_setting(engine, PARTNER_COMPANIES_SOURCE_URL_KEY) or "").strip()
    if stored and stored not in LEGACY_PARTNER_COMPANIES_REGISTRY_URLS:
        return stored
    env_value = os.getenv("PARTNER_COMPANIES_SOURCE_URL", "").strip()
    if env_value and env_value not in LEGACY_PARTNER_COMPANIES_REGISTRY_URLS:
        return env_value
    return PARTNER_COMPANIES_REGISTRY_CURRENT_URL
>>>>>>> gitlab-backend/master
