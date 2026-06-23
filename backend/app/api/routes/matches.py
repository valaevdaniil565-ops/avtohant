from typing import Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text

from app.services.app_settings import OWN_BENCH_SOURCE_URL_KEY, get_setting
from app.services.own_specialists import ensure_own_specialists_registry_table
from app.use_cases.matching import list_live_own_bench_matches, list_recent_matches
from backend.app.api.deps import get_source_fetcher
from backend.app.db.session import get_engine

router = APIRouter()


class MatchFeedbackRequest(BaseModel):
    action: Literal["approve", "reject", "approved", "rejected"]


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


@router.get("")
def list_matches(
    with_live_refs: bool = False,
    limit: int = Query(default=10000, ge=1, le=10000),
    scope: str | None = Query(default=None, pattern="^(own|partner|all)?$"),
) -> dict[str, object]:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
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
    feedback = "approved" if payload.action in {"approve", "approved"} else "rejected"
    query = text(
        """
        UPDATE matches
        SET hr_feedback = :feedback,
            updated_at = NOW()
        WHERE vacancy_id = CAST(:vacancy_id AS uuid)
          AND specialist_id = CAST(:specialist_id AS uuid)
        RETURNING id, vacancy_id, specialist_id, hr_feedback
        """
    )
    with engine.begin() as connection:
        row = connection.execute(
            query,
            {
                "feedback": feedback,
                "vacancy_id": vacancy_id,
                "specialist_id": specialist_id,
            },
        ).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Match not found")
    return {"status": "ok", "item": dict(row)}
