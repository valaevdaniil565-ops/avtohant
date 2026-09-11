import traceback
from pathlib import Path
<<<<<<< HEAD

from fastapi import APIRouter

from app.use_cases.entities import preview_manual_matches
=======
from uuid import uuid4

from fastapi import APIRouter, Depends

from app.services.auth import require_current_user
from app.use_cases.imports import OUR_FUNNEL_PARTNER_NAME, process_text_import
from app.use_cases.entities import preview_manual_matches
from backend.app.api.deps import get_ollama_client, get_repo
>>>>>>> gitlab-backend/master
from backend.app.api.schemas import ManualRunRequest, ManualRunResponse
from backend.app.db.session import get_engine

router = APIRouter()


@router.post("", response_model=ManualRunResponse)
<<<<<<< HEAD
def preview_manual_run(payload: ManualRunRequest) -> ManualRunResponse:
    try:
        result = preview_manual_matches(
            get_engine(),
=======
def preview_manual_run(
    payload: ManualRunRequest,
    current_user: dict = Depends(require_current_user),
) -> ManualRunResponse:
    try:
        engine = get_engine()
        manual_import_job_id = None
        imported_vacancies = 0
        imported_vacancy_id = None
        import_status = None
        if payload.mode == "vacancy" and str(payload.text or "").strip():
            added_by_name = str(current_user.get("full_name") or current_user.get("email") or "").strip()
            manual_import_job_id = str(uuid4())
            summary = process_text_import(
                manual_import_job_id,
                engine=engine,
                repo=get_repo(),
                ollama=get_ollama_client(),
                text=payload.text,
                forced_type="VACANCY",
                manual_run=True,
                partner_company=OUR_FUNNEL_PARTNER_NAME,
                added_by_user_id=str(current_user.get("id") or ""),
                added_by_name=added_by_name,
                rate=payload.rate,
            )
            imported_vacancies = int(summary.vacancies or 0)
            import_status = "completed" if imported_vacancies else "failed"
            imported_vacancy_id = next(
                (
                    str(ref.get("entity_id") or "").strip()
                    for ref in (summary.entity_refs or [])
                    if str(ref.get("entity_type") or "") == "vacancy" and str(ref.get("entity_id") or "").strip()
                ),
                "",
            ) or None
        result = preview_manual_matches(
            engine,
>>>>>>> gitlab-backend/master
            mode=payload.mode,
            text_value=payload.text,
            limit=payload.limit,
            rate=payload.rate,
<<<<<<< HEAD
        )
=======
            vacancy_id=imported_vacancy_id,
        )
        result["manual_import_job_id"] = manual_import_job_id
        result["imported_vacancies"] = imported_vacancies
        result["import_status"] = import_status
>>>>>>> gitlab-backend/master
        return ManualRunResponse(**result)
    except Exception:
        log_path = Path(".run") / "manual_run_error.log"
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(traceback.format_exc(), encoding="utf-8")
        raise
