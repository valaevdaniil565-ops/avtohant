from fastapi import APIRouter, Query

from app.use_cases.matching import list_recent_matches
from backend.app.api.deps import get_source_fetcher
from backend.app.db.session import get_engine

router = APIRouter()


@router.get("")
def list_matches(
    with_live_refs: bool = False,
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
