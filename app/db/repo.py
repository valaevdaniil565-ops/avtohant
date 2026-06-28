# app/db/repo.py
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
import re
from typing import Any, Optional

from sqlalchemy import create_engine, text

from app.services.app_settings import OWN_BENCH_DEFAULT_URL, OWN_BENCH_SOURCE_URL_KEY, get_effective_setting
from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import default_rate_for_role_mapping, ensure_specialty_catalog, load_role_dictionary, map_role
from app.services.text_safety import normalize_payload_for_storage, normalize_text_for_storage
from app.services.vacancy_lifecycle import resolve_vacancy_expires_at
from app.use_cases import matching as matching_use_cases

log = logging.getLogger(__name__)

VECTOR_DIM = 768

def generate_synthetic_id(role: str, stack: list[str], grade: Optional[str], rate_hint: Optional[int]) -> str:
    role_n = (role or "").strip().lower()
    grade_n = (grade or "").strip().lower()
    stack_n = sorted([s.strip().lower() for s in (stack or []) if s and s.strip()])
    rate_bucket = (rate_hint or 0) // 10000
    normalized = f"{role_n}|{stack_n}|{grade_n}|{rate_bucket}"
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]


def generate_specialist_synthetic_id(data: dict[str, Any]) -> str:
    resume_url = _real_url(data.get("resume_url") or data.get("cv_url")).lower()
    if not resume_url:
        source_urls = data.get("source_urls") or []
        if isinstance(source_urls, list):
            for value in source_urls:
                candidate = _real_url(value).lower()
                if candidate:
                    resume_url = candidate
                    break
    if resume_url:
        return hashlib.sha256(f"specialist|resume|{resume_url}".encode("utf-8")).hexdigest()[:16]

    name = re.sub(r"\s+", " ", str(data.get("name") or "").strip().lower())
    role = re.sub(r"\s+", " ", str(data.get("role") or "").strip().lower())
    location = re.sub(r"\s+", " ", str(data.get("location") or "").strip().lower())
    stack = sorted([str(s).strip().lower() for s in (data.get("stack") or []) if str(s).strip()])
    if name:
        normalized = f"specialist|name|{name}|{role}|{location}|{stack}"
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:16]

    rate_hint = data.get("rate_min") or data.get("rate_max")
    return generate_synthetic_id(str(data.get("role") or ""), list(data.get("stack") or []), data.get("grade"), rate_hint)


def _real_url(value: Any) -> str:
    candidate = str(value or "").strip()
    return candidate if candidate.lower().startswith(("http://", "https://")) else ""


def build_search_text(entity: dict) -> str:
    parts: list[str] = []
    role_value = entity.get("canonical_role") or entity.get("role")
    if role_value:
        parts.append(f"Роль: {role_value}")
    if entity.get("stack"):
        parts.append("Технологии: " + ", ".join(entity["stack"]))
    if entity.get("grade"):
        parts.append(f"Уровень: {entity['grade']}")
    exp = entity.get("experience_years") or entity.get("experience_years_min")
    if exp:
        parts.append(f"Опыт: {exp} лет")
    if entity.get("description"):
        parts.append(str(entity["description"])[:500])
    return " | ".join(parts)


@dataclass
class SearchHit:
    id: str
    role: str
    stack: list[str]
    grade: Optional[str]
    rate_min: Optional[int]
    rate_max: Optional[int]
    currency: Optional[str]
    location: Optional[str]
    similarity: float
    source_url: Optional[str]


class Repo:
    def __init__(self, database_url: str):
        self.engine = create_engine(database_url, pool_pre_ping=True)

    def upsert_vacancy(
        self,
        data: dict,
        original_text: str,
        embedding: Optional[list[float]],
        status: str,
        expires_days: int = 30,
    ) -> str:
        data = normalize_payload_for_storage(dict(data or {}))
        original_text = normalize_text_for_storage(original_text) or ""
        stack = data.get("stack") or []
        role_entries = load_role_dictionary(self.engine)
        ensure_specialty_catalog(self.engine, role_entries)
        role_mapping = map_role(
            role_entries,
            role=data.get("role"),
            description=" ".join(str(part or "") for part in [data.get("description"), original_text] if part),
            stack=stack,
        )
        if role_mapping.get("role_mapped") and role_mapping.get("canonical_role"):
            data["role"] = role_mapping["canonical_role"]
        else:
            data["role"] = "Unknown"
            data["close_reason"] = data.get("close_reason") or "invalid_vacancy:role_not_in_dictionary"
            status = "hidden"

        role = data.get("role") or "Unknown"
        stack = data.get("stack") or []
        grade = normalize_grade(data.get("grade"))
        data["grade"] = grade
        data["specialty_number"] = role_mapping.get("specialty_number")
        if not data.get("rate_min") and not data.get("rate_max"):
            default_rate = default_rate_for_role_mapping(role_entries, role_mapping, grade)
            if default_rate:
                data["rate_max"] = default_rate
        exp = data.get("experience_years_min")
        if data.get("experience_years_min") == data.get("experience_years_max"):
            exp = data.get("experience_years_min")
        rate_hint = data.get("rate_min") or data.get("rate_max")
        syn = generate_synthetic_id(role, stack, grade, rate_hint)
        expires_at = resolve_vacancy_expires_at(data, original_text)

        emb_json = json.dumps(embedding) if embedding and len(embedding) == VECTOR_DIM else None
        if embedding and len(embedding) != VECTOR_DIM:
            log.warning("Embedding dim %s != %s, storing NULL embedding", len(embedding), VECTOR_DIM)

        q = text(
            """
            INSERT INTO vacancies(
              synthetic_id, role, specialty_number, stack, grade, experience_years,
              rate_min, rate_max, currency, company, location,
              description, original_text, embedding, status, expires_at, close_reason, closed_at
            )
            VALUES (
              CAST(:syn AS varchar), CAST(:role AS text), :specialty_number, CAST(:stack AS jsonb), CAST(:grade AS varchar), :exp,
              :rmin, :rmax, COALESCE(CAST(:cur AS varchar), 'RUB'), CAST(:company AS text), CAST(:loc AS text),
              CAST(:desc AS text), CAST(:orig AS text),
              CASE WHEN CAST(:emb AS text) IS NULL THEN NULL ELSE CAST(CAST(:emb AS text) AS vector) END,
              CAST(:status AS varchar),
              :expires_at,
              CAST(:close_reason AS text),
              CASE WHEN CAST(:status AS varchar)='closed' THEN NOW() ELSE NULL END
            )
            ON CONFLICT(synthetic_id) DO UPDATE
              SET role = CASE
                    WHEN NULLIF(EXCLUDED.role, '') IS NOT NULL AND EXCLUDED.role <> 'Unknown'
                    THEN EXCLUDED.role
                    ELSE vacancies.role
                  END,
                  stack = CASE
                    WHEN EXCLUDED.stack IS NOT NULL AND jsonb_array_length(EXCLUDED.stack) > 0
                    THEN EXCLUDED.stack
                    ELSE vacancies.stack
                  END,
                  specialty_number = COALESCE(EXCLUDED.specialty_number, vacancies.specialty_number),
                  grade = COALESCE(EXCLUDED.grade, vacancies.grade),
                  experience_years = COALESCE(EXCLUDED.experience_years, vacancies.experience_years),
                  rate_min = COALESCE(EXCLUDED.rate_min, vacancies.rate_min),
                  rate_max = COALESCE(EXCLUDED.rate_max, vacancies.rate_max),
                  currency = COALESCE(EXCLUDED.currency, vacancies.currency),
                  company = COALESCE(NULLIF(EXCLUDED.company, ''), vacancies.company),
                  location = COALESCE(NULLIF(EXCLUDED.location, ''), vacancies.location),
                  description = COALESCE(NULLIF(EXCLUDED.description, ''), vacancies.description),
                  original_text = COALESCE(NULLIF(EXCLUDED.original_text, ''), vacancies.original_text),
                  embedding = COALESCE(EXCLUDED.embedding, vacancies.embedding),
                  status = COALESCE(EXCLUDED.status, vacancies.status),
                  expires_at = EXCLUDED.expires_at,
                  close_reason = COALESCE(NULLIF(EXCLUDED.close_reason, ''), vacancies.close_reason),
                  closed_at = CASE
                    WHEN COALESCE(EXCLUDED.status, vacancies.status) = 'closed' THEN NOW()
                    ELSE NULL
                  END,
                  updated_at = NOW()
            RETURNING id
            """
        )
        with self.engine.begin() as c:
            vid = c.execute(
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
                    "cur": data.get("currency"),
                    "company": data.get("company"),
                    "loc": data.get("location"),
                    "desc": data.get("description") or None,
                    "orig": original_text,
                    "emb": emb_json,
                    "status": status,
                    "expires_at": expires_at,
                    "close_reason": data.get("close_reason"),
                },
            ).scalar_one()
        return str(vid)

    def upsert_specialist(
        self,
        data: dict,
        original_text: str,
        embedding: Optional[list[float]],
        status: str,
        expires_days: int = 30,
    ) -> str:
        data = normalize_payload_for_storage(dict(data or {}))
        original_text = normalize_text_for_storage(original_text) or ""
        stack = data.get("stack") or []
        role_entries = load_role_dictionary(self.engine)
        ensure_specialty_catalog(self.engine, role_entries)
        role_mapping = map_role(
            role_entries,
            role=data.get("role"),
            description=" ".join(str(part or "") for part in [data.get("description"), original_text] if part),
            stack=stack,
        )
        if role_mapping.get("role_mapped") and role_mapping.get("canonical_role"):
            data["role"] = role_mapping["canonical_role"]
            if not stack:
                stack = [str(role_mapping["canonical_role"])]
                data["stack"] = stack
        else:
            data["role"] = "Unknown"
            status = "hidden"

        role = data.get("role") or "Unknown"
        grade = normalize_grade(data.get("grade"))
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
        syn = generate_specialist_synthetic_id(data)

        emb_json = json.dumps(embedding) if embedding and len(embedding) == VECTOR_DIM else None
        if embedding and len(embedding) != VECTOR_DIM:
            log.warning("Embedding dim %s != %s, storing NULL embedding", len(embedding), VECTOR_DIM)

        q = text(
            """
            INSERT INTO specialists(
              synthetic_id, role, specialty_number, stack, grade, experience_years,
              rate_min, rate_max, currency, location,
              is_internal,
              description, original_text, embedding, status, expires_at, hired_at
            )
            VALUES (
              CAST(:syn AS varchar), CAST(:role AS text), :specialty_number, CAST(:stack AS jsonb), CAST(:grade AS varchar), :exp,
              :rmin, :rmax, COALESCE(CAST(:cur AS varchar), 'RUB'), CAST(:loc AS text),
              :is_internal,
              CAST(:desc AS text), CAST(:orig AS text),
              CASE WHEN CAST(:emb AS text) IS NULL THEN NULL ELSE CAST(CAST(:emb AS text) AS vector) END,
              CAST(:status AS varchar),
              NOW() + (:expires_days || ' days')::interval,
              CASE WHEN CAST(:status AS varchar)='hired' THEN NOW() ELSE NULL END
            )
            ON CONFLICT(synthetic_id) DO UPDATE
              SET role = EXCLUDED.role,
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
                  expires_at = NOW() + (:expires_days || ' days')::interval,
                  hired_at = CASE WHEN CAST(:status AS varchar)='hired' THEN NOW() ELSE NULL END,
                  updated_at = NOW(),
                  is_internal = COALESCE(EXCLUDED.is_internal, specialists.is_internal)
            RETURNING id
            """
        )
        with self.engine.begin() as c:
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
                    "cur": data.get("currency"),
                    "loc": data.get("location"),
                    "is_internal": data.get("is_internal"),
                    "desc": data.get("description") or None,
                    "orig": original_text,
                    "emb": emb_json,
                    "status": status,
                    "expires_days": expires_days,
                },
            ).scalar_one()
        return str(sid)

    def insert_source(
        self,
        entity_type: str,
        entity_id: str,
        channel_id: int,
        message_id: int,
        chat_title: Optional[str],
        sender_id: Optional[int],
        sender_name: Optional[str],
        message_url: Optional[str],
        source_type: str,
        raw_text: Optional[str],
    ) -> None:
        q = text(
            """
            INSERT INTO sources(
              entity_type, entity_id,
              channel_id, message_id,
              chat_title, sender_id, sender_name,
              message_url, source_type, raw_text
            )
            VALUES (
              :etype, :eid,
              :cid, :mid,
              :ctitle, :sid, :sname,
              :url, :stype, :raw
            )
            ON CONFLICT(channel_id, message_id) DO NOTHING
            """
        )
        with self.engine.begin() as c:
            c.execute(
                q,
                {
                    "etype": entity_type,
                    "eid": entity_id,
                    "cid": channel_id,
                    "mid": message_id,
                    "ctitle": chat_title,
                    "sid": sender_id,
                    "sname": sender_name,
                    "url": message_url,
                    "stype": source_type,
                    "raw": raw_text,
                },
            )

    def search_specialists(self, query_emb: Optional[list[float]], query_text: str, limit: int = 10) -> list[SearchHit]:
        own_url = get_effective_setting(self.engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL) or ""
        visible_specialist_filter = matching_use_cases._visible_specialist_filter_sql("s")
        if query_emb and len(query_emb) == VECTOR_DIM:
            emb_json = json.dumps(query_emb)
            q = text(
                f"""
                SELECT
                  s.id, s.role, s.stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location,
                  GREATEST(0.0, LEAST(1.0, 1 - (s.embedding <=> CAST(:q AS vector)))) AS sim,
                  (
                    SELECT message_url FROM sources
                    WHERE entity_type='specialist' AND entity_id=s.id AND message_url IS NOT NULL
                    ORDER BY created_at DESC
                    LIMIT 1
                  ) AS url
                FROM specialists s
                WHERE {visible_specialist_filter}
                  AND s.embedding IS NOT NULL
                ORDER BY s.embedding <=> CAST(:q AS vector)
                LIMIT :lim
                """
            )
            with self.engine.begin() as c:
                rows = c.execute(q, {"q": emb_json, "lim": limit, "own_url": own_url}).mappings().all()
            return [
                SearchHit(
                    id=str(r["id"]),
                    role=r["role"],
                    stack=r["stack"] or [],
                    grade=r["grade"],
                    rate_min=r["rate_min"],
                    rate_max=r["rate_max"],
                    currency=r["currency"],
                    location=r["location"],
                    similarity=float(r["sim"] or 0.0),
                    source_url=r["url"],
                )
                for r in rows
            ]

        q = text(
            f"""
            SELECT
              s.id, s.role, s.stack, s.grade, s.rate_min, s.rate_max, s.currency, s.location,
              0.0 AS sim,
              (
                SELECT message_url FROM sources
                WHERE entity_type='specialist' AND entity_id=s.id AND message_url IS NOT NULL
                ORDER BY created_at DESC
                LIMIT 1
              ) AS url
            FROM specialists s
            WHERE {visible_specialist_filter}
              AND (
                LOWER(s.role) LIKE LOWER(:q)
                OR LOWER(COALESCE(s.description,'')) LIKE LOWER(:q)
                OR LOWER(s.original_text) LIKE LOWER(:q)
              )
            ORDER BY s.updated_at DESC
            LIMIT :lim
            """
        )
        with self.engine.begin() as c:
            rows = c.execute(q, {"q": f"%{query_text[:80]}%", "lim": limit, "own_url": own_url}).mappings().all()
        return [
            SearchHit(
                id=str(r["id"]),
                role=r["role"],
                stack=r["stack"] or [],
                grade=r["grade"],
                rate_min=r["rate_min"],
                rate_max=r["rate_max"],
                currency=r["currency"],
                location=r["location"],
                similarity=float(r["sim"] or 0.0),
                source_url=r["url"],
            )
            for r in rows
        ]

    def search_vacancies(self, query_emb: Optional[list[float]], query_text: str, limit: int = 10) -> list[SearchHit]:
        if query_emb and len(query_emb) == VECTOR_DIM:
            emb_json = json.dumps(query_emb)
            q = text(
                """
                SELECT
                  v.id, v.role, v.stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location,
                  GREATEST(0.0, LEAST(1.0, 1 - (v.embedding <=> CAST(:q AS vector)))) AS sim,
                  (
                    SELECT message_url FROM sources
                    WHERE entity_type='vacancy' AND entity_id=v.id AND message_url IS NOT NULL
                    ORDER BY created_at DESC
                    LIMIT 1
                  ) AS url
                FROM vacancies v
                WHERE v.status='active'
                  AND (v.expires_at IS NULL OR v.expires_at > NOW())
                  AND v.embedding IS NOT NULL
                ORDER BY v.embedding <=> CAST(:q AS vector)
                LIMIT :lim
                """
            )
            with self.engine.begin() as c:
                rows = c.execute(q, {"q": emb_json, "lim": limit}).mappings().all()
            return [
                SearchHit(
                    id=str(r["id"]),
                    role=r["role"],
                    stack=r["stack"] or [],
                    grade=r["grade"],
                    rate_min=r["rate_min"],
                    rate_max=r["rate_max"],
                    currency=r["currency"],
                    location=r["location"],
                    similarity=float(r["sim"] or 0.0),
                    source_url=r["url"],
                )
                for r in rows
            ]

        q = text(
            """
            SELECT
              v.id, v.role, v.stack, v.grade, v.rate_min, v.rate_max, v.currency, v.location,
              0.0 AS sim,
              (
                SELECT message_url FROM sources
                WHERE entity_type='vacancy' AND entity_id=v.id AND message_url IS NOT NULL
                ORDER BY created_at DESC
                LIMIT 1
              ) AS url
            FROM vacancies v
            WHERE v.status='active'
              AND (v.expires_at IS NULL OR v.expires_at > NOW())
              AND (
                LOWER(v.role) LIKE LOWER(:q)
                OR LOWER(COALESCE(v.description,'')) LIKE LOWER(:q)
                OR LOWER(v.original_text) LIKE LOWER(:q)
              )
            ORDER BY v.updated_at DESC
            LIMIT :lim
            """
        )
        with self.engine.begin() as c:
            rows = c.execute(q, {"q": f"%{query_text[:80]}%", "lim": limit}).mappings().all()
        return [
            SearchHit(
                id=str(r["id"]),
                role=r["role"],
                stack=r["stack"] or [],
                grade=r["grade"],
                rate_min=r["rate_min"],
                rate_max=r["rate_max"],
                currency=r["currency"],
                location=r["location"],
                similarity=float(r["sim"] or 0.0),
                source_url=r["url"],
            )
            for r in rows
        ]

    def upsert_matches(self, vacancy_id: str, specialist_hits: list[SearchHit]) -> None:
        q = text(
            """
            INSERT INTO matches(vacancy_id, specialist_id, similarity_score, rank)
            VALUES (:vid, :sid, :score, :rank)
            ON CONFLICT(vacancy_id, specialist_id) DO UPDATE
              SET similarity_score=EXCLUDED.similarity_score,
                  rank=EXCLUDED.rank,
                  updated_at=NOW()
            """
        )
        with self.engine.begin() as c:
            for i, h in enumerate(specialist_hits, start=1):
                c.execute(q, {"vid": vacancy_id, "sid": h.id, "score": float(h.similarity), "rank": i})

    def upsert_matches_reverse(self, specialist_id: str, vacancy_hits: list[SearchHit]) -> None:
        q = text(
            """
            INSERT INTO matches(vacancy_id, specialist_id, similarity_score, rank)
            VALUES (:vid, :sid, :score, :rank)
            ON CONFLICT(vacancy_id, specialist_id) DO UPDATE
              SET similarity_score=EXCLUDED.similarity_score,
                  rank=EXCLUDED.rank,
                  updated_at=NOW()
            """
        )
        with self.engine.begin() as c:
            for i, h in enumerate(vacancy_hits, start=1):
                c.execute(q, {"vid": h.id, "sid": specialist_id, "score": float(h.similarity), "rank": i})

    def find_source_by_url(self, url: str) -> Optional[dict[str, Any]]:
        q = text(
            """
            SELECT id, entity_type, entity_id, message_url
            FROM sources
            WHERE message_url = :url
            ORDER BY created_at DESC
            LIMIT 1
            """
        )
        with self.engine.begin() as c:
            row = c.execute(q, {"url": url}).mappings().first()
        return dict(row) if row else None

    def hide_entity(self, entity_type: str, entity_id: str) -> None:
        if entity_type == "vacancy":
            q = text("UPDATE vacancies SET status='hidden', updated_at=NOW() WHERE id=:id")
        else:
            q = text("UPDATE specialists SET status='hidden', updated_at=NOW() WHERE id=:id")
        with self.engine.begin() as c:
            c.execute(q, {"id": entity_id})

    def export_rows(self, table: str, only_active: bool) -> tuple[list[str], list[tuple]]:
        where = ""
        params: dict[str, Any] = {}
        if only_active and table in ("vacancies", "specialists"):
            if table == "specialists":
                where = f"WHERE {matching_use_cases._visible_specialist_filter_sql('s')}"
                table_sql = "specialists s"
                params["own_url"] = get_effective_setting(self.engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL) or ""
            else:
                where = f"WHERE {matching_use_cases._active_vacancy_filter_sql('v')}"
                table_sql = "vacancies v"
        else:
            table_sql = table
        q = text(f"SELECT * FROM {table_sql} {where} ORDER BY created_at DESC")
        with self.engine.begin() as c:
            res = c.execute(q, params)
            cols = list(res.keys())
            rows = res.fetchall()
        return cols, rows

    def export_sources_rows(self, only_active: bool) -> tuple[list[str], list[tuple]]:
        if not only_active:
            q = text("SELECT * FROM sources ORDER BY created_at DESC")
            params: dict[str, Any] = {}
        else:
            own_url = get_effective_setting(self.engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL) or ""
            q = text(
                f"""
                SELECT s.*
                FROM sources s
                LEFT JOIN vacancies v ON s.entity_type='vacancy' AND s.entity_id=v.id
                LEFT JOIN specialists sp ON s.entity_type='specialist' AND s.entity_id=sp.id
                WHERE (v.id IS NOT NULL AND {matching_use_cases._active_vacancy_filter_sql('v')})
                   OR (sp.id IS NOT NULL AND {matching_use_cases._visible_specialist_filter_sql('sp')})
                ORDER BY s.created_at DESC
                """
            )
            params = {"own_url": own_url}
        with self.engine.begin() as c:
            res = c.execute(q, params)
            cols = list(res.keys())
            rows = res.fetchall()
        return cols, rows

    def export_matches_rows(self, only_active: bool) -> tuple[list[str], list[tuple]]:
        if not only_active:
            q = text("SELECT * FROM matches ORDER BY created_at DESC")
            params: dict[str, Any] = {}
        else:
            own_url = get_effective_setting(self.engine, OWN_BENCH_SOURCE_URL_KEY, "OWN_BENCH_SOURCE_URL", OWN_BENCH_DEFAULT_URL) or ""
            q = text(
                f"""
                SELECT m.*
                FROM matches m
                JOIN vacancies v ON m.vacancy_id=v.id
                JOIN specialists s ON m.specialist_id=s.id
                WHERE {matching_use_cases._active_vacancy_filter_sql('v')}
                  AND {matching_use_cases._visible_specialist_filter_sql('s')}
                ORDER BY m.created_at DESC
                """
            )
            params = {"own_url": own_url}
        with self.engine.begin() as c:
            res = c.execute(q, params)
            cols = list(res.keys())
            rows = res.fetchall()
        return cols, rows
