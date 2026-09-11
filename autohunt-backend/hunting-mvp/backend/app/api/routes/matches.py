<<<<<<< HEAD
from fastapi import APIRouter, Query

from app.use_cases.matching import list_recent_matches
=======
from typing import Literal
import re
import uuid

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text

from app.services.audit_log import write_audit_event
from app.services.app_settings import OWN_BENCH_SOURCE_URL_KEY, get_effective_own_bench_source_url
from app.services.own_specialists import ensure_own_specialists_registry_table
from app.use_cases.matching import count_recent_matches, list_recent_matches
>>>>>>> gitlab-backend/master
from backend.app.api.deps import get_source_fetcher
from backend.app.db.session import get_engine

router = APIRouter()
<<<<<<< HEAD
=======
_MATCH_FEEDBACK_READY = False


class MatchFeedbackRequest(BaseModel):
    action: Literal["approve", "reject", "approved", "rejected"]
    reason_code: str | None = None
    reason_text: str | None = None
    comment: str | None = None
    score: float | None = None
    rank: int | None = None


REJECT_REASON_LABELS = {
    "role_mismatch": "Не та роль",
    "stack_mismatch": "Не подходит стек",
    "grade_mismatch": "Не подходит грейд",
    "rate_mismatch": "Ставка специалиста выше бюджета",
    "location_mismatch": "Не подходит формат/локация",
    "hidden_or_wrong_specialist": "Специалист скрыт или неактуален",
    "bad_vacancy": "Вакансия невалидна",
    "duplicate": "Дубль совпадения",
    "other": "Другое",
}


def _resolve_specialist_match_id(engine, specialist_id: str | None, specialist_public_id: int | None) -> str | None:
    public_id = specialist_public_id if isinstance(specialist_public_id, int) else None
    raw_id = str(specialist_id or "").strip()
    if raw_id:
        try:
            return str(uuid.UUID(raw_id))
        except ValueError:
            if raw_id.isdigit():
                public_id = int(raw_id)
            else:
                match = re.fullmatch(r"S-?(\d+)", raw_id, flags=re.IGNORECASE)
                if not match:
                    raise HTTPException(status_code=400, detail="invalid_specialist_id")
                public_id = int(match.group(1))
    if not public_id:
        return None
    if not hasattr(engine, "begin"):
        return None
    with engine.begin() as connection:
        row = connection.execute(
            text("SELECT id FROM specialists WHERE public_id = :public_id LIMIT 1"),
            {"public_id": int(public_id)},
        ).first()
    if not row:
        return None
    return str(row[0])


def _match_identity(item: dict[str, object]) -> tuple[object, object]:
    return item.get("vacancy_id"), item.get("specialist_id")


def _merge_match_items(*groups: list[dict[str, object]]) -> list[dict[str, object]]:
    merged: list[dict[str, object]] = []
    seen: set[tuple[object, object]] = set()
    for group in groups:
        for item in group:
            key = _match_identity(item)
            if key in seen:
                continue
            seen.add(key)
            merged.append(item)
    return merged


def _own_bench_url(engine) -> str:
    return get_effective_own_bench_source_url(engine)


def _ensure_match_feedback_storage(engine) -> None:
    global _MATCH_FEEDBACK_READY
    if _MATCH_FEEDBACK_READY:
        return
    with engine.begin() as connection:
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_reason VARCHAR(80)"))
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_comment TEXT"))
        connection.execute(text("ALTER TABLE matches ADD COLUMN IF NOT EXISTS hr_feedback_at TIMESTAMPTZ"))
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS match_feedback_events (
                  id UUID PRIMARY KEY,
                  match_id UUID,
                  vacancy_id UUID NOT NULL,
                  specialist_id UUID NOT NULL,
                  action VARCHAR(20) NOT NULL,
                  reason_code VARCHAR(80),
                  reason_text TEXT,
                  comment TEXT,
                  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        connection.execute(
            text(
                """
                CREATE INDEX IF NOT EXISTS idx_match_feedback_events_pair_created
                ON match_feedback_events(vacancy_id, specialist_id, created_at DESC)
                """
            )
        )
    _MATCH_FEEDBACK_READY = True


def _normalize_match_feedback_payload(payload: MatchFeedbackRequest) -> dict[str, object]:
    feedback = "approved" if payload.action in {"approve", "approved"} else "rejected"
    reason_code = str(payload.reason_code or "").strip()
    comment = str(payload.comment or "").strip()[:1200]
    reason_text = str(payload.reason_text or "").strip()[:500]
    if feedback == "rejected":
        if reason_code not in REJECT_REASON_LABELS:
            raise HTTPException(status_code=400, detail="reject_reason_required")
        if reason_code == "other" and not comment:
            raise HTTPException(status_code=400, detail="reject_comment_required_for_other")
        reason_text = reason_text or REJECT_REASON_LABELS[reason_code]
    else:
        reason_code = ""
        reason_text = ""
        comment = ""

    return {
        "feedback": feedback,
        "reason_code": reason_code,
        "reason_text": reason_text,
        "comment": comment,
        "score": max(0.0, min(1.0, float(payload.score or 0.0))),
        "rank": max(1, min(int(payload.rank if payload.rank is not None else 9999), 9999)),
    }
>>>>>>> gitlab-backend/master


@router.get("")
def list_matches(
    with_live_refs: bool = False,
<<<<<<< HEAD
    limit: int = Query(default=200, ge=1, le=1000),
    scope: str | None = Query(default=None, pattern="^(own|partner|all)?$"),
) -> dict[str, object]:
    items = list_recent_matches(
        get_engine(),
        limit=limit,
        source_fetcher=get_source_fetcher() if with_live_refs else None,
    )
    if scope == "own":
        items = [item for item in items if bool(item.get("is_internal")) or bool(item.get("is_own_bench_source"))]
    elif scope == "partner":
        items = [item for item in items if not bool(item.get("is_internal")) and not bool(item.get("is_own_bench_source"))]
    return {
        "status": "ok",
        "items": items,
    }
=======
    limit: int = Query(default=100, ge=1, le=20000),
    offset: int = Query(default=0, ge=0),
    scope: str | None = Query(default=None, pattern="^(own|partner|all)?$"),
    specialist_id: str | None = None,
    specialist_public_id: int | None = None,
    vacancies_today: bool = False,
    matches_today: bool = False,
    fields: str = Query(default="lite"),
    include_total: bool = Query(default=True),
) -> dict[str, object]:
    if not isinstance(limit, int):
        limit = int(getattr(limit, "default", 100) or 100)
    if not isinstance(offset, int):
        offset = int(getattr(offset, "default", 0) or 0)
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    _ensure_match_feedback_storage(engine)
    normalized_specialist_id = _resolve_specialist_match_id(engine, specialist_id, specialist_public_id)
    specialist_filter_requested = bool(str(specialist_id or "").strip() or isinstance(specialist_public_id, int))
    if specialist_filter_requested and not normalized_specialist_id:
        return {"status": "ok", "items": [], "limit": limit, "offset": offset, "total": 0}
    own_bench_url = _own_bench_url(engine)
    lite = str(fields or "lite").strip().lower() != "full"
    match_filters = {"offset": offset, "lite": lite}
    if normalized_specialist_id:
        match_filters["specialist_id"] = normalized_specialist_id
    if vacancies_today:
        match_filters["vacancies_today"] = True
    if matches_today:
        match_filters["matches_today"] = True
    if scope == "own":
        items = list_recent_matches(
            engine,
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="own",
            own_bench_url=own_bench_url,
            **match_filters,
        )
    elif scope == "partner":
        items = list_recent_matches(
            engine,
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="partner",
            own_bench_url=own_bench_url,
            **match_filters,
        )
    else:
        items = list_recent_matches(
            engine,
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            own_bench_url=own_bench_url,
            **match_filters,
        )
    total = (
        count_recent_matches(
            engine,
            source_scope=scope if scope in {"own", "partner"} else None,
            own_bench_url=own_bench_url,
            specialist_id=normalized_specialist_id,
            vacancies_today=vacancies_today,
            matches_today=matches_today,
        )
        if include_total and offset == 0
        else len(items)
    )
    return {
        "status": "ok",
        "items": items,
        "limit": limit,
        "offset": offset,
        "total": total,
    }


@router.post("/{vacancy_id}/{specialist_id}/feedback")
def set_match_feedback(vacancy_id: str, specialist_id: str, payload: MatchFeedbackRequest) -> dict[str, object]:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    _ensure_match_feedback_storage(engine)
    normalized = _normalize_match_feedback_payload(payload)
    feedback = str(normalized["feedback"])
    reason_code = str(normalized["reason_code"])
    reason_text = str(normalized["reason_text"])
    comment = str(normalized["comment"])
    score = float(normalized["score"])
    rank = int(normalized["rank"])
    query = text(
        """
        INSERT INTO matches(
          vacancy_id,
          specialist_id,
          similarity_score,
          rank,
          hr_feedback,
          hr_feedback_reason,
          hr_feedback_comment,
          hr_feedback_at
        )
        VALUES (
          CAST(:vacancy_id AS uuid),
          CAST(:specialist_id AS uuid),
          :score,
          :rank,
          :feedback,
          NULLIF(:reason_code, ''),
          NULLIF(:comment, ''),
          NOW()
        )
        ON CONFLICT(vacancy_id, specialist_id) DO UPDATE
          SET hr_feedback = EXCLUDED.hr_feedback,
              hr_feedback_reason = EXCLUDED.hr_feedback_reason,
              hr_feedback_comment = EXCLUDED.hr_feedback_comment,
              hr_feedback_at = NOW(),
              updated_at = NOW()
        RETURNING id, vacancy_id, specialist_id, hr_feedback, hr_feedback_reason, hr_feedback_comment, hr_feedback_at
        """
    )
    with engine.begin() as connection:
        row = connection.execute(
            query,
            {
                "feedback": feedback,
                "reason_code": reason_code,
                "comment": comment,
                "score": score,
                "rank": rank,
                "vacancy_id": vacancy_id,
                "specialist_id": specialist_id,
            },
        ).mappings().first()
        if row:
            connection.execute(
                text(
                    """
                    INSERT INTO match_feedback_events(
                      id,
                      match_id,
                      vacancy_id,
                      specialist_id,
                      action,
                      reason_code,
                      reason_text,
                      comment
                    )
                    VALUES (
                      CAST(:id AS uuid),
                      CAST(:match_id AS uuid),
                      CAST(:vacancy_id AS uuid),
                      CAST(:specialist_id AS uuid),
                      :action,
                      NULLIF(:reason_code, ''),
                      NULLIF(:reason_text, ''),
                      NULLIF(:comment, '')
                    )
                    """
                ),
                {
                    "id": str(uuid.uuid4()),
                    "match_id": str(row["id"]),
                    "vacancy_id": vacancy_id,
                    "specialist_id": specialist_id,
                    "action": feedback,
                    "reason_code": reason_code,
                    "reason_text": reason_text,
                    "comment": comment,
                },
            )
    if not row:
        raise HTTPException(status_code=404, detail="Match not found")
    write_audit_event(
        engine,
        event_type="matches.feedback_saved",
        entity_type="match",
        entity_id=str(row["id"]),
        payload={
            "vacancy_id": vacancy_id,
            "specialist_id": specialist_id,
            "feedback": feedback,
            "reason_code": reason_code or None,
        },
    )
    return {"status": "ok", "item": dict(row)}
>>>>>>> gitlab-backend/master
