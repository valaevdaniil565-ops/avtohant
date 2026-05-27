from fastapi import APIRouter, Query

from app.use_cases.matching import list_recent_matches
from backend.app.api.deps import get_source_fetcher
from backend.app.db.session import get_engine

router = APIRouter()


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


@router.get("")
def list_matches(
    with_live_refs: bool = False,
    limit: int = Query(default=200, ge=1, le=1000),
    scope: str | None = Query(default=None, pattern="^(own|partner|all)?$"),
) -> dict[str, object]:
    if scope == "own":
        items = list_recent_matches(
            get_engine(),
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="own",
        )
    elif scope == "partner":
        items = list_recent_matches(
            get_engine(),
            limit=limit,
            source_fetcher=get_source_fetcher() if with_live_refs else None,
            source_scope="partner",
        )
    else:
        engine = get_engine()
        source_fetcher = get_source_fetcher() if with_live_refs else None
        items = _merge_match_items(
            list_recent_matches(engine, limit=limit, source_fetcher=source_fetcher),
            list_recent_matches(engine, limit=limit, source_fetcher=source_fetcher, source_scope="own"),
        )
    return {
        "status": "ok",
        "items": items,
    }
