<<<<<<< HEAD
from fastapi import APIRouter, HTTPException, Query

from app.use_cases.entities import count_vacancies, get_vacancy, get_vacancy_matches, list_sources_for_entity, list_vacancies
from backend.app.api.serializers import normalize_row
from backend.app.api.deps import get_ollama_client
from backend.app.api.schemas import MatchHit, MatchListResponse, MatchScoreComponents, SourceTraceItem, VacancyDetailResponse, VacancyItem, VacancyListResponse
=======
from fastapi import APIRouter, BackgroundTasks, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text

from app.use_cases.entities import (
    count_vacancies,
    get_vacancy,
    get_vacancy_matches,
    get_vacancy_stored_matches,
    list_sources_for_entity,
    list_vacancies,
    run_vacancy_match_progressive,
)
from app.use_cases.jobs import complete_job, enqueue_vacancy_match, fail_job, get_job
from backend.app.api.serializers import normalize_row
from backend.app.api.deps import get_ollama_client
from backend.app.api.schemas import (
    MatchHit,
    MatchListResponse,
    MatchScoreComponents,
    SourceTraceItem,
    VacancyDetailResponse,
    VacancyItem,
    VacancyListResponse,
    VacancyMatchStartResponse,
)
>>>>>>> gitlab-backend/master
from backend.app.db.session import get_engine

router = APIRouter()


<<<<<<< HEAD
@router.get("", response_model=VacancyListResponse)
def list_vacancies_endpoint(limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)) -> VacancyListResponse:
    engine = get_engine()
    items = [VacancyItem(**normalize_row(row)) for row in list_vacancies(engine, limit=limit, offset=offset)]
    total = count_vacancies(engine)
    return VacancyListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get("/{vacancy_id}", response_model=VacancyDetailResponse)
def get_vacancy_endpoint(vacancy_id: str) -> VacancyDetailResponse:
    engine = get_engine()
    item = get_vacancy(engine, vacancy_id)
    if item is None:
        raise HTTPException(status_code=404, detail="vacancy_not_found")
    sources = [SourceTraceItem(**{**normalize_row(row), "source_meta": row.get("source_meta") or {}}) for row in list_sources_for_entity(engine, "vacancy", vacancy_id)]
    return VacancyDetailResponse(item=VacancyItem(**normalize_row(item)), sources=sources)


@router.get("/{vacancy_id}/matches", response_model=MatchListResponse)
def get_vacancy_matches_endpoint(vacancy_id: str, limit: int = Query(default=20, ge=1, le=100)) -> MatchListResponse:
    vacancy, hits = get_vacancy_matches(get_engine(), get_ollama_client(), vacancy_id, limit=limit)
    if vacancy is None:
        raise HTTPException(status_code=404, detail="vacancy_not_found")
    items = [
=======
class VacancyTotalResponse(BaseModel):
    total: int
    pipeline_stage: str


def _default_score_components(hit: dict) -> MatchScoreComponents:
    return MatchScoreComponents(
        **(
            hit.get("score_components")
            or {
                "primary_score": 0.0,
                "stack_score": 0.0,
                "semantic_score": 0.0,
                "secondary_score": 0.0,
                "grade_score": 0.0,
                "rate_score": 0.0,
                "location_score": 0.0,
                "final_score": float(hit.get("sim") or 0.0),
                "stack_overlap": [],
                "breakdown": {},
            }
        )
    )


def _match_hits_from_rows(hits: list[dict]) -> list[MatchHit]:
    return [
>>>>>>> gitlab-backend/master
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
        )
        for hit in hits
    ]
    return MatchListResponse(entity_type="vacancy", entity_id=vacancy_id, items=items, total=len(items))
=======
            score_components=_default_score_components(hit),
        )
        for hit in hits
    ]


def _run_vacancy_match_background(job_id: str, vacancy_id: str, limit: int) -> None:
    engine = get_engine()
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE jobs
                SET status = 'processing',
                    started_at = COALESCE(started_at, NOW()),
                    updated_at = NOW()
                WHERE id = CAST(:job_id AS uuid)
                """
            ),
            {"job_id": job_id},
        )
    try:
        result = run_vacancy_match_progressive(
            engine,
            get_ollama_client(),
            job_id,
            vacancy_id,
            limit=limit,
        )
        complete_job(engine, job_id, result)
    except Exception as exc:
        fail_job(engine, job_id, error=f"{type(exc).__name__}: {exc}", retryable=False)


@router.get("", response_model=VacancyListResponse)
def list_vacancies_endpoint(
    limit: int = Query(default=5000, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
    pipeline_stage: str = Query(default="funnel"),
    sort_by: str = Query(default="published_desc"),
    fields: str = Query(default="lite"),
    include_total: bool = Query(default=True),
) -> VacancyListResponse:
    engine = get_engine()
    stage = str(pipeline_stage or "funnel").strip().lower()
    if stage not in {"inbox", "funnel", "all"}:
        stage = "funnel"
    lite = str(fields or "lite").strip().lower() != "full"
    items = [
        VacancyItem(**normalize_row(row))
        for row in list_vacancies(
            engine,
            limit=limit,
            offset=offset,
            pipeline_stage=stage,
            sort_by=sort_by,
            lite=lite,
        )
    ]
    total = count_vacancies(engine, pipeline_stage=stage) if include_total and offset == 0 else len(items)
    return VacancyListResponse(items=items, total=total, limit=limit, offset=offset)


@router.get("/total", response_model=VacancyTotalResponse)
def count_vacancies_endpoint(
    pipeline_stage: str = Query(default="funnel"),
) -> VacancyTotalResponse:
    engine = get_engine()
    stage = str(pipeline_stage or "funnel").strip().lower()
    if stage not in {"inbox", "funnel", "all"}:
        stage = "funnel"
    return VacancyTotalResponse(
        total=count_vacancies(engine, pipeline_stage=stage),
        pipeline_stage=stage,
    )


@router.get("/{vacancy_id}", response_model=VacancyDetailResponse)
def get_vacancy_endpoint(vacancy_id: str) -> VacancyDetailResponse:
    engine = get_engine()
    item = get_vacancy(engine, vacancy_id)
    if item is None:
        raise HTTPException(status_code=404, detail="vacancy_not_found")
    sources = [SourceTraceItem(**{**normalize_row(row), "source_meta": row.get("source_meta") or {}}) for row in list_sources_for_entity(engine, "vacancy", vacancy_id)]
    return VacancyDetailResponse(item=VacancyItem(**normalize_row(item)), sources=sources)


@router.get("/{vacancy_id}/matches", response_model=MatchListResponse)
def get_vacancy_matches_endpoint(
    vacancy_id: str,
    limit: int = Query(default=20, ge=1, le=100),
    source: str = Query(default="stored"),
) -> MatchListResponse:
    engine = get_engine()
    source_mode = str(source or "stored").strip().lower()
    if source_mode == "live":
        vacancy, hits = get_vacancy_matches(get_engine(), get_ollama_client(), vacancy_id, limit=limit)
    else:
        vacancy, hits = get_vacancy_stored_matches(engine, vacancy_id, limit=limit)
    if vacancy is None:
        raise HTTPException(status_code=404, detail="vacancy_not_found")
    items = _match_hits_from_rows(hits)
    return MatchListResponse(entity_type="vacancy", entity_id=vacancy_id, items=items, total=len(items))


@router.post("/{vacancy_id}/match-specialists", response_model=VacancyMatchStartResponse)
def match_vacancy_specialists_endpoint(
    vacancy_id: str,
    background_tasks: BackgroundTasks,
    limit: int = Query(default=20, ge=1, le=100),
) -> VacancyMatchStartResponse:
    engine = get_engine()
    vacancy = get_vacancy(engine, vacancy_id)
    if vacancy is None:
        raise HTTPException(status_code=404, detail="vacancy_not_found")

    job = enqueue_vacancy_match(engine, vacancy_id=vacancy_id, limit=limit)
    if str(job.status or "").lower() == "queued":
        background_tasks.add_task(_run_vacancy_match_background, job.id, vacancy_id, limit)

    _, stored_hits = get_vacancy_stored_matches(engine, vacancy_id, limit=limit)
    refreshed_job = get_job(engine, job.id) or job
    result_payload = dict(refreshed_job.result or {})
    progress = int(result_payload.get("progress") or 0)
    matched_so_far = int(result_payload.get("matched_so_far") or len(stored_hits))
    phase = str(result_payload.get("phase") or "").strip() or None

    return VacancyMatchStartResponse(
        entity_id=vacancy_id,
        job_id=job.id,
        status=str(refreshed_job.status or "queued"),
        items=_match_hits_from_rows(stored_hits),
        total=len(stored_hits),
        progress=progress,
        matched_so_far=matched_so_far,
        phase=phase,
    )
>>>>>>> gitlab-backend/master
