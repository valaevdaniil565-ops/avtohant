from fastapi import APIRouter, HTTPException, Query
<<<<<<< HEAD

from app.use_cases.entities import count_specialists, get_specialist, get_specialist_matches, list_sources_for_entity, list_specialists
from backend.app.api.serializers import normalize_row
from backend.app.api.deps import get_ollama_client
from backend.app.api.schemas import MatchHit, MatchListResponse, MatchScoreComponents, SourceTraceItem, SpecialistDetailResponse, SpecialistItem, SpecialistListResponse
from backend.app.db.session import get_engine

router = APIRouter()
=======
import logging

from app.services.own_specialists import ensure_own_specialists_registry_table
from app.use_cases.entities import count_specialists, count_specialists_by_scope, get_specialist, get_specialist_matches, list_sources_for_entity, list_specialists
from backend.app.api.serializers import normalize_row
from backend.app.api.deps import get_ollama_client
from backend.app.api.schemas import MatchHit, MatchListResponse, MatchScoreComponents, SourceTraceItem, SpecialistDetailResponse, SpecialistItem, SpecialistListResponse, SpecialistTotalsResponse
from backend.app.db.session import get_engine

router = APIRouter()
log = logging.getLogger(__name__)


def _specialist_item_or_none(row: dict) -> SpecialistItem | None:
    payload = normalize_row(row)
    try:
        return SpecialistItem(**payload)
    except Exception:
        log.exception("Skipping specialist %s: response validation failed", payload.get("id"))
        return None
>>>>>>> gitlab-backend/master


@router.get("", response_model=SpecialistListResponse)
def list_specialists_endpoint(
<<<<<<< HEAD
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    bench_scope: str = Query(default="all", pattern="^(all|own|partner)$"),
) -> SpecialistListResponse:
    engine = get_engine()
    items = [SpecialistItem(**normalize_row(row)) for row in list_specialists(engine, limit=limit, offset=offset, bench_scope=bench_scope)]
    total = count_specialists(engine, bench_scope=bench_scope)
    return SpecialistListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get("/{specialist_id}", response_model=SpecialistDetailResponse)
def get_specialist_endpoint(specialist_id: str) -> SpecialistDetailResponse:
    engine = get_engine()
    item = get_specialist(engine, specialist_id)
    if item is None:
        raise HTTPException(status_code=404, detail="specialist_not_found")
    sources = [SourceTraceItem(**{**normalize_row(row), "source_meta": row.get("source_meta") or {}}) for row in list_sources_for_entity(engine, "specialist", specialist_id)]
    return SpecialistDetailResponse(item=SpecialistItem(**normalize_row(item)), sources=sources)
=======
    limit: int = Query(default=100, ge=0, le=5000),
    offset: int = Query(default=0, ge=0),
    bench_scope: str = Query(default="all", pattern="^(all|own|partner)$"),
    partner: str | None = Query(default=None),
    fields: str = Query(default="lite"),
    include_total: bool = Query(default=True),
) -> SpecialistListResponse:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    lite = str(fields or "lite").strip().lower() != "full"
    if limit <= 0:
        total = count_specialists(engine, bench_scope=bench_scope, partner=partner) if include_total else 0
        return SpecialistListResponse(items=[], total=total, limit=limit, offset=offset)
    rows = list_specialists(engine, limit=limit, offset=offset, bench_scope=bench_scope, partner=partner, lite=lite)
    items = [item for item in (_specialist_item_or_none(row) for row in rows) if item is not None]
    total = count_specialists(engine, bench_scope=bench_scope, partner=partner) if include_total and offset == 0 else len(items)
    return SpecialistListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get("/totals", response_model=SpecialistTotalsResponse)
def specialists_totals_endpoint(partner: str | None = Query(default=None)) -> SpecialistTotalsResponse:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    totals = count_specialists_by_scope(engine, partner=partner)
    return SpecialistTotalsResponse(**totals)


@router.get("/{specialist_id}", response_model=SpecialistDetailResponse)
def get_specialist_endpoint(specialist_id: str) -> SpecialistDetailResponse:
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    item = get_specialist(engine, specialist_id)
    if item is None:
        raise HTTPException(status_code=404, detail="specialist_not_found")
    item_model = _specialist_item_or_none(item)
    if item_model is None:
        raise HTTPException(status_code=404, detail="specialist_not_found")
    sources = [SourceTraceItem(**{**normalize_row(row), "source_meta": row.get("source_meta") or {}}) for row in list_sources_for_entity(engine, "specialist", specialist_id)]
    return SpecialistDetailResponse(item=item_model, sources=sources)
>>>>>>> gitlab-backend/master


@router.get("/{specialist_id}/matches", response_model=MatchListResponse)
def get_specialist_matches_endpoint(specialist_id: str, limit: int = Query(default=20, ge=1, le=100)) -> MatchListResponse:
<<<<<<< HEAD
    specialist, hits = get_specialist_matches(get_engine(), get_ollama_client(), specialist_id, limit=limit)
=======
    engine = get_engine()
    ensure_own_specialists_registry_table(engine)
    specialist, hits = get_specialist_matches(engine, get_ollama_client(), specialist_id, limit=limit)
>>>>>>> gitlab-backend/master
    if specialist is None:
        raise HTTPException(status_code=404, detail="specialist_not_found")
    items = [
        MatchHit(
            id=str(hit["id"]),
            role=str(hit.get("role") or "Unknown"),
            stack=list(hit.get("stack") or []),
            grade=hit.get("grade"),
            rate_min=hit.get("rate_min"),
            rate_max=hit.get("rate_max"),
            currency=hit.get("currency"),
            location=hit.get("location"),
            is_internal=hit.get("is_internal"),
            is_own_bench_source=hit.get("is_own_bench_source"),
            source_url=hit.get("url"),
            source_display=hit.get("source_display"),
            score=float(hit.get("sim") or 0.0),
<<<<<<< HEAD
            score_components=MatchScoreComponents(**(hit.get("score_components") or {"semantic_score": 0.0, "secondary_score": 0.0, "grade_score": 0.0, "rate_score": 0.0, "location_score": 0.0, "final_score": float(hit.get("sim") or 0.0), "stack_overlap": []})),
=======
            score_components=MatchScoreComponents(**(hit.get("score_components") or {"primary_score": 0.0, "stack_score": 0.0, "semantic_score": 0.0, "secondary_score": 0.0, "grade_score": 0.0, "rate_score": 0.0, "location_score": 0.0, "final_score": float(hit.get("sim") or 0.0), "stack_overlap": [], "breakdown": {}})),
>>>>>>> gitlab-backend/master
        )
        for hit in hits
    ]
    return MatchListResponse(entity_type="specialist", entity_id=specialist_id, items=items, total=len(items))
