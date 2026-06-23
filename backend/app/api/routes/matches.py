from typing import Literal
import uuid

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text

from app.services.audit_log import write_audit_event
from app.services.app_settings import OWN_BENCH_SOURCE_URL_KEY, get_setting
from app.services.own_specialists import ensure_own_specialists_registry_table
from app.use_cases.matching import list_live_own_bench_matches, list_recent_matches
from backend.app.api.deps import get_source_fetcher
from backend.app.db.session import get_engine

router = APIRouter()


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
    return str(get_setting(engine, OWN_BENCH_SOURCE_URL_KEY) or "").strip()


def _ensure_match_feedback_storage(engine) -> None:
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
        "rank": max(1, min(int(payload.rank or 9999), 9999)),
    }


@router.get("")
def list_matches(
    with_live_refs: bool = False,
    limit: int = Query(default=10000, ge=1, le=10000),
    scope: str | None = Query(default=None, pattern="^(own|partner|all)?$"),
) -> dict[str, object]:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    _ensure_match_feedback_storage(engine)
    own_bench_url = _own_bench_url(engine)
    if scope == "own":
        items = list_recent_matches(
            engine,
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="own",
            own_bench_url=own_bench_url,
        )
        if not items:
            items = list_live_own_bench_matches(engine, limit=limit, own_bench_url=own_bench_url)
    elif scope == "partner":
        items = list_recent_matches(
            engine,
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="partner",
            own_bench_url=own_bench_url,
        )
    else:
        source_fetcher = get_source_fetcher() if with_live_refs else None
        items = _merge_match_items(
            list_recent_matches(engine, limit=limit, source_fetcher=source_fetcher, own_bench_url=own_bench_url),
            list_recent_matches(engine, limit=limit, source_fetcher=source_fetcher, source_scope="own", own_bench_url=own_bench_url),
            list_recent_matches(engine, limit=limit, source_fetcher=source_fetcher, source_scope="partner", own_bench_url=own_bench_url),
        )
        if not any(bool(item.get("is_own_bench_source")) for item in items):
            items = _merge_match_items(items, list_live_own_bench_matches(engine, limit=limit, own_bench_url=own_bench_url))
    return {
        "status": "ok",
        "items": items,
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
