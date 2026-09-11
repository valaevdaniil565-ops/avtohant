from __future__ import annotations

import json
import re
from typing import Any, Optional

from sqlalchemy import text

<<<<<<< HEAD
=======
from app.services.text_safety import normalize_payload_for_storage, normalize_text_for_storage

>>>>>>> gitlab-backend/master

def normalize_source_index(locator: Optional[str], fallback: Optional[int] = None) -> str:
    text_value = (locator or "").strip()
    match = re.search(r"(\d+)$", text_value)
    if match:
        return match.group(1)
    if fallback is not None:
        return str(int(fallback))
    return "-"


def compose_source_display(
    *,
    manager_name: str,
    canonical_url: Optional[str],
    external_url: Optional[str],
    external_locator: Optional[str],
    source_kind: str,
    entity_index: Optional[int] = None,
    sheet_name: Optional[str] = None,
    table_index: Optional[int] = None,
) -> str:
    if external_url:
        parts = [
            f"Менеджер: {manager_name}",
            f"Ссылка на файл: {external_url}",
        ]
        if sheet_name:
            parts.append(f"Лист: {sheet_name}")
        if table_index:
            parts.append(f"Таблица: {int(table_index)}")
        parts.append(f"Индекс: {normalize_source_index(external_locator, entity_index)}")
        return "; ".join(parts)
    if source_kind == "archive_post" and canonical_url:
        return (
            f"Менеджер: {manager_name}; "
            f"Ссылка на архив-пост: {canonical_url}; "
            f"Индекс: {normalize_source_index(None, entity_index)}"
        )
    if canonical_url:
        return f"Менеджер: {manager_name}; Ссылка на сообщение: {canonical_url}"
    return f"Менеджер: {manager_name}"


def build_source_meta(
    *,
    base_meta: Optional[dict[str, Any]],
    manager_name: str,
    canonical_url: Optional[str],
    external_url: Optional[str],
    external_locator: Optional[str],
    source_kind: str,
    entity_index: Optional[int] = None,
    source_sender_name: Optional[str] = None,
) -> dict[str, Any]:
    trace_meta = dict(base_meta or {})
    sheet_name = str(trace_meta.get("sheet_name") or trace_meta.get("table_name") or "").strip() or None
    table_index = trace_meta.get("table_index")
    source_display = compose_source_display(
        manager_name=manager_name,
        canonical_url=canonical_url,
        external_url=external_url,
        external_locator=external_locator,
        source_kind=source_kind,
        entity_index=entity_index,
        sheet_name=sheet_name,
        table_index=int(table_index) if table_index not in (None, "") else None,
    )
    out = dict(trace_meta)
    out["manager_name"] = manager_name
    out["source_kind"] = source_kind
    out["source_display"] = source_display
    if external_locator:
        out["source_index"] = normalize_source_index(external_locator, entity_index)
    elif entity_index is not None and source_kind == "archive_post":
        out["source_index"] = str(int(entity_index))
    if source_sender_name:
        out["source_sender_name"] = source_sender_name
    return out


def ensure_sources_extra_columns(engine) -> None:
    ddl = [
        "ALTER TABLE sources ADD COLUMN IF NOT EXISTS source_meta JSONB",
        "ALTER TABLE sources ADD COLUMN IF NOT EXISTS external_url VARCHAR(1024)",
        "ALTER TABLE sources ADD COLUMN IF NOT EXISTS external_kind VARCHAR(64)",
        "ALTER TABLE sources ADD COLUMN IF NOT EXISTS external_locator VARCHAR(128)",
<<<<<<< HEAD
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS is_internal BOOLEAN DEFAULT FALSE",
        "ALTER TABLE channels ADD COLUMN IF NOT EXISTS source_kind VARCHAR(20) DEFAULT 'chat'",
=======
        "ALTER TABLE vacancies ADD COLUMN IF NOT EXISTS specialty_number INTEGER",
        "ALTER TABLE vacancies ADD COLUMN IF NOT EXISTS close_reason TEXT",
        "ALTER TABLE vacancies ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS is_internal BOOLEAN DEFAULT FALSE",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS specialty_number INTEGER",
        "ALTER TABLE specialists ADD COLUMN IF NOT EXISTS hired_at TIMESTAMPTZ",
        "ALTER TABLE channels ADD COLUMN IF NOT EXISTS source_kind VARCHAR(20) DEFAULT 'chat'",
        "CREATE INDEX IF NOT EXISTS idx_sources_entity_lookup_created ON sources(entity_type, entity_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_sources_message_url ON sources(message_url)",
        "CREATE INDEX IF NOT EXISTS idx_matches_created_score_rank ON matches(created_at DESC, similarity_score DESC, rank ASC)",
>>>>>>> gitlab-backend/master
    ]
    with engine.begin() as connection:
        for query in ddl:
            connection.execute(text(query))


def insert_source(
    engine,
    *,
    entity_type: str,
    entity_id: str,
    channel_id: int,
    message_id: int,
    chat_title: Optional[str],
    sender_id: Optional[int],
    sender_name: Optional[str],
    message_url: Optional[str],
    raw_text: str,
<<<<<<< HEAD
    idx: int,
=======
    idx: int = 0,
>>>>>>> gitlab-backend/master
    source_type: Optional[str] = None,
    external_url: Optional[str] = None,
    external_kind: Optional[str] = None,
    external_locator: Optional[str] = None,
    source_meta: Optional[dict[str, Any]] = None,
<<<<<<< HEAD
) -> None:
    source_mid = int(message_id) * 1000 + int(idx)
=======
    message_id_is_final: bool = False,
    overwrite_on_conflict: bool = False,
) -> None:
    """audit/PRIORITY.md, С4 -- message_id_is_final and overwrite_on_conflict
    exist so app/services/own_specialists.py's own-bench registry sync can
    call this instead of hand-rolling the same INSERT/ON CONFLICT SQL
    (_upsert_registry_source used to). Both default to the original,
    idx-derived-message_id / merge-on-conflict behavior every existing caller
    already relies on -- only the registry sync opts into the alternatives:
    it already computes a final, stable message_id itself (a content hash,
    not a Telegram message id to multiplex with idx), and it wants each sync
    pass to be the authoritative full state of that row, not merged with
    whatever was there before.
    """
    source_mid = int(message_id) if message_id_is_final else int(message_id) * 1000 + int(idx)
    if overwrite_on_conflict:
        conflict_sql = """
        ON CONFLICT(channel_id, message_id) DO UPDATE
          SET entity_type = EXCLUDED.entity_type,
              entity_id = EXCLUDED.entity_id,
              chat_title = EXCLUDED.chat_title,
              sender_id = EXCLUDED.sender_id,
              sender_name = EXCLUDED.sender_name,
              message_url = EXCLUDED.message_url,
              source_type = EXCLUDED.source_type,
              raw_text = EXCLUDED.raw_text,
              external_url = EXCLUDED.external_url,
              external_kind = EXCLUDED.external_kind,
              external_locator = EXCLUDED.external_locator,
              source_meta = EXCLUDED.source_meta
        """
    else:
        conflict_sql = """
        ON CONFLICT(channel_id, message_id) DO UPDATE
          SET entity_type = EXCLUDED.entity_type,
              entity_id = EXCLUDED.entity_id,
              chat_title = COALESCE(EXCLUDED.chat_title, sources.chat_title),
              sender_id = COALESCE(EXCLUDED.sender_id, sources.sender_id),
              sender_name = COALESCE(EXCLUDED.sender_name, sources.sender_name),
              message_url = COALESCE(EXCLUDED.message_url, sources.message_url),
              source_type = COALESCE(EXCLUDED.source_type, sources.source_type),
              raw_text = COALESCE(NULLIF(EXCLUDED.raw_text, ''), sources.raw_text),
              external_url = COALESCE(EXCLUDED.external_url, sources.external_url),
              external_kind = COALESCE(EXCLUDED.external_kind, sources.external_kind),
              external_locator = COALESCE(EXCLUDED.external_locator, sources.external_locator),
              source_meta = COALESCE(EXCLUDED.source_meta, sources.source_meta)
        """
>>>>>>> gitlab-backend/master
    query = text(
        """
        INSERT INTO sources(
          entity_type, entity_id,
          channel_id, message_id,
          chat_title, sender_id, sender_name,
          message_url, source_type, raw_text,
          external_url, external_kind, external_locator, source_meta
        )
        VALUES (
          :etype, :eid,
          :cid, :mid,
          :ctitle, :sid, :sname,
          :url, :stype, :raw,
          :external_url, :external_kind, :external_locator, CAST(:source_meta AS jsonb)
        )
<<<<<<< HEAD
        ON CONFLICT(channel_id, message_id) DO NOTHING
        """
=======
        """
        + conflict_sql
>>>>>>> gitlab-backend/master
    )
    with engine.begin() as connection:
        connection.execute(
            query,
            {
                "etype": entity_type,
                "eid": entity_id,
                "cid": int(channel_id),
                "mid": source_mid,
<<<<<<< HEAD
                "ctitle": chat_title,
                "sid": sender_id,
                "sname": sender_name,
                "url": message_url,
                "stype": source_type or "manual",
                "raw": raw_text,
                "external_url": external_url,
                "external_kind": external_kind,
                "external_locator": external_locator,
                "source_meta": json.dumps(source_meta or {}, ensure_ascii=False),
=======
                "ctitle": normalize_text_for_storage(chat_title, max_len=255),
                "sid": sender_id,
                "sname": normalize_text_for_storage(sender_name, max_len=255),
                "url": message_url,
                "stype": source_type or "manual",
                "raw": normalize_text_for_storage(raw_text) or "",
                "external_url": external_url,
                "external_kind": normalize_text_for_storage(external_kind, max_len=64),
                "external_locator": normalize_text_for_storage(external_locator, max_len=128),
                "source_meta": json.dumps(normalize_payload_for_storage(source_meta or {}), ensure_ascii=True),
>>>>>>> gitlab-backend/master
            },
        )


def find_source_entities_by_message_url(engine, url: str) -> list[dict[str, Any]]:
    with engine.begin() as connection:
        rows = connection.execute(
            text(
                """
                SELECT id, entity_type, entity_id, message_url, source_type, external_url, external_kind, created_at
                FROM sources
                WHERE message_url = :url
                ORDER BY created_at DESC
                LIMIT 50
                """
            ),
            {"url": url},
        ).mappings().all()
    return [dict(row) for row in rows]


def soft_hide_entities(engine, items: list[dict[str, Any]]) -> int:
    updated = 0
    with engine.begin() as connection:
        for item in items:
            entity_type = item.get("entity_type")
            entity_id = item.get("entity_id")
            if not entity_type or not entity_id:
                continue
            if entity_type == "vacancy":
                connection.execute(text("UPDATE vacancies SET status='hidden', updated_at=NOW() WHERE id=:id"), {"id": entity_id})
                updated += 1
            elif entity_type == "specialist":
                connection.execute(text("UPDATE specialists SET status='hidden', updated_at=NOW() WHERE id=:id"), {"id": entity_id})
                updated += 1
    return updated


def list_recent_sources(engine, limit: int = 20) -> list[dict[str, Any]]:
    query = text(
        """
        SELECT
          id,
          entity_type,
          entity_id,
          message_url,
          source_type,
          external_url,
          external_kind,
          external_locator,
          source_meta,
          created_at
        FROM sources
        ORDER BY created_at DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": limit}).mappings().all()
    return [dict(row) for row in rows]


def list_recent_imports(engine, limit: int = 20) -> list[dict[str, Any]]:
    query = text(
        """
        SELECT
          source_type,
          external_kind,
          external_url,
          COUNT(*) AS items_count,
          MAX(created_at) AS last_seen_at
        FROM sources
        WHERE external_url IS NOT NULL OR source_type IN ('telegram_attachment', 'external_link', 'manual_line_split', 'forward_chat_archive')
        GROUP BY source_type, external_kind, external_url
        ORDER BY MAX(created_at) DESC
        LIMIT :limit
        """
    )
    with engine.begin() as connection:
        rows = connection.execute(query, {"limit": limit}).mappings().all()
    return [dict(row) for row in rows]
