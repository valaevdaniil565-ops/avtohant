from backend.app.api.schemas import VacancyMatchStartResponse


def test_vacancy_match_is_a_supported_job_kind():
    from app.use_cases.jobs import _JOB_KINDS

    assert "vacancy_match" in _JOB_KINDS


def test_vacancy_match_start_response_is_async():
    payload = VacancyMatchStartResponse(
        entity_id="11111111-1111-1111-1111-111111111111",
        job_id="22222222-2222-2222-2222-222222222222",
        status="queued",
        progress=8,
        matched_so_far=0,
        phase="search",
    )
    dumped = payload.model_dump()
    assert dumped["async_mode"] is True
    assert dumped["job_id"] == "22222222-2222-2222-2222-222222222222"
    assert dumped["phase"] == "search"


def test_vacancy_matches_endpoint_prefers_stored_source():
    from backend.app.api.routes import vacancies

    source = open(vacancies.__file__, encoding="utf-8").read()
    assert 'source: str = Query(default="stored")' in source
    assert "get_vacancy_stored_matches" in source
    assert "VacancyMatchStartResponse" in source
    assert "background_tasks.add_task" in source
