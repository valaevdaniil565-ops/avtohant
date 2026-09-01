from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.use_cases import jobs as jobs_mod
from app.use_cases.imports import ImportSummary
from app.use_cases.jobs import JobRecord, _as_job_uuid, execute_job, should_requeue_deduped_job


def _job(**kwargs) -> JobRecord:
    now = datetime.now(timezone.utc)
    payload = {
        "id": str(uuid4()),
        "kind": "import_file",
        "status": "processing",
        "payload": {},
        "result": {},
        "error": None,
        "dedupe_key": None,
        "attempts": 0,
        "max_attempts": 2,
        "available_at": now,
        "scheduled_at": now,
        "started_at": now,
        "finished_at": None,
        "created_at": now,
        "updated_at": now,
    }
    payload.update(kwargs)
    return JobRecord(**payload)


def test_invalid_entity_id_is_rejected():
    from app.use_cases.entities import _as_entity_uuid

    assert _as_entity_uuid("not-a-uuid") is None
    assert _as_entity_uuid("") is None
    valid = str(uuid4())
    assert _as_entity_uuid(valid) == valid
    assert _as_job_uuid("not-a-uuid") is None
    assert _as_job_uuid("") is None
    assert _as_job_uuid("  ") is None
    valid = str(uuid4())
    assert _as_job_uuid(valid) == valid


def test_failed_deduped_jobs_are_requeued():
    assert should_requeue_deduped_job("failed") is True
    assert should_requeue_deduped_job("completed") is False
    assert should_requeue_deduped_job("queued") is False
    assert should_requeue_deduped_job("processing") is False


def test_import_file_keeps_upload_on_failure(tmp_path, monkeypatch):
    file_path = tmp_path / "job_upload.bin"
    file_path.write_bytes(b"payload")

    def boom(*_args, **_kwargs):
        raise RuntimeError("ollama down")

    monkeypatch.setattr(jobs_mod.import_use_cases, "process_file_import", boom)
    job = _job(payload={"file_path": str(file_path), "filename": "upload.bin", "mime_type": "text/plain"})

    with pytest.raises(RuntimeError, match="ollama down"):
        execute_job(None, job, repo=None, ollama=None)

    assert file_path.exists()


def test_import_file_keeps_upload_on_success_until_worker_cleanup(tmp_path, monkeypatch):
    file_path = tmp_path / "job_upload.bin"
    file_path.write_bytes(b"payload")

    monkeypatch.setattr(
        jobs_mod.import_use_cases,
        "process_file_import",
        lambda *_args, **_kwargs: ImportSummary(vacancies=1),
    )
    job = _job(payload={"file_path": str(file_path), "filename": "upload.bin", "mime_type": "text/plain"})

    result = execute_job(None, job, repo=None, ollama=None)

    assert result["vacancies"] == 1
    assert file_path.exists()
    jobs_mod._cleanup_job_artifacts(job)
    assert not file_path.exists()


def test_import_file_missing_file_is_not_retryable(tmp_path):
    job = _job(payload={"file_path": str(tmp_path / "missing.bin"), "filename": "upload.bin"})
    with pytest.raises(jobs_mod.NonRetryableJobError):
        execute_job(None, job, repo=None, ollama=None)


def test_telegram_edit_gets_distinct_dedupe_key():
    original = jobs_mod.telegram_ingest_dedupe_key(channel_id=1, message_id=2, source="source")
    edited = jobs_mod.telegram_ingest_dedupe_key(channel_id=1, message_id=2, source="source", edited_at="2026-08-17T12:00:00")
    assert original.endswith(":orig")
    assert original != edited


def test_import_summary_ignores_extra_result_fields():
    from backend.app.api.routes.imports import _summary_from_result

    summary = _summary_from_result(
        {
            "vacancies": 2,
            "window_start": "2026-08-17",
            "errors": "boom",
            "entity_refs": [{"entity_type": "vacancy", "entity_id": "abc"}, {"bad": True}],
        }
    )
    assert summary.vacancies == 2
    assert summary.errors == ["boom"]
    assert summary.entity_refs[0].entity_id == "abc"


def test_normalize_row_fills_empty_role():
    from backend.app.api.serializers import normalize_row
    from backend.app.api.schemas import VacancyItem

    item = VacancyItem(**normalize_row({"id": "1", "role": None, "stack": []}))
    assert item.role == "Unknown"


def test_list_vacancies_uses_sql_pagination():
    import inspect
    from app.use_cases import entities

    list_source = inspect.getsource(entities.list_vacancies)
    count_source = inspect.getsource(entities.count_vacancies)
    assert "LIMIT :limit OFFSET :offset" in list_source
    assert "COUNT(*)" in count_source
    assert "list_visible_vacancies" not in count_source
