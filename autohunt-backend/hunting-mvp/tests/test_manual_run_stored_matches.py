from app.use_cases import entities


def test_preview_manual_matches_supplements_stored_own_matches(monkeypatch):
    engine = object()
    vacancy = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Python Developer",
        "stack": ["Python"],
        "grade": "Middle",
    }
    own_hit = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "Python Developer",
        "stack": ["Python"],
        "grade": "Middle",
        "location": "Remote",
        "sim": 0.81,
        "is_internal": True,
        "is_own_bench_source": True,
        "score_components": {"final_score": 0.81, "stack_overlap": ["python"]},
    }
    calls = []

    monkeypatch.setattr(
        entities.matching_use_cases,
        "build_manual_query_entity",
        lambda text_value, *, mode, rate_value=None: ({"role": "Project Manager", "stack": ["Scrum"]}, {"role": "Project Manager"}),
    )
    monkeypatch.setattr(entities.matching_use_cases, "find_active_vacancy_for_manual_text", lambda engine_arg, text: vacancy)
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")

    def fake_stored_matches(engine_arg, vacancy_arg, *, limit, own_bench_url=None, source_scope=None):
        calls.append(source_scope)
        if source_scope == "own":
            return [own_hit]
        return []

    monkeypatch.setattr(entities.matching_use_cases, "list_stored_specialist_matches_for_vacancy", fake_stored_matches)

    result = entities.preview_manual_matches(engine, mode="vacancy", text_value="Python Developer vacancy", limit=10)
    own_section = next(section for section in result["sections"] if section["id"] == "own")

    assert calls == [None, "own", "partner"]
    assert result["matched_profile"] == "Python Developer"
    assert own_section["items"][0]["id"] == own_hit["id"]
    assert own_section["items"][0]["source_bucket"] == "own"


def test_preview_manual_matches_uses_stored_vacancies_for_known_specialist(monkeypatch):
    engine = object()
    specialist = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "UX / UI",
        "stack": ["UX", "UI"],
        "grade": "Middle",
    }
    vacancy_hit = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Product Designer",
        "stack": ["UX", "UI", "Figma"],
        "grade": "Middle",
        "location": "Remote",
        "sim": 0.79,
        "score_components": {"final_score": 0.79, "stack_overlap": ["ux", "ui"]},
    }

    monkeypatch.setattr(
        entities.matching_use_cases,
        "build_manual_query_entity",
        lambda text_value, *, mode, rate_value=None: ({"role": "UX / UI", "stack": ["UX", "UI"]}, {"role": "UX / UI"}),
    )
    monkeypatch.setattr(entities.matching_use_cases, "find_active_specialist_for_manual_text", lambda engine_arg, text, *, own_bench_url=None: specialist)
    monkeypatch.setattr(entities.matching_use_cases, "list_stored_vacancy_matches_for_specialist", lambda engine_arg, specialist_arg, *, limit: [vacancy_hit])
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")

    result = entities.preview_manual_matches(engine, mode="bench", text_value="UX / UI specialist", limit=10)
    section = result["sections"][0]

    assert result["mode"] == "bench"
    assert result["matched_profile"] == "UX / UI"
    assert section["id"] == "vacancies"
    assert section["items"][0]["id"] == vacancy_hit["id"]
    assert section["items"][0]["score"] == 79


def test_preview_manual_matches_falls_back_to_active_vacancies(monkeypatch):
    engine = object()
    vacancy_hit = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Python Developer",
        "description": "Need Python backend developer",
        "stack": ["Python", "FastAPI"],
        "grade": "Middle",
        "rate_min": 2500,
        "rate_max": 2500,
        "currency": "RUB",
    }

    monkeypatch.setattr(
        entities.matching_use_cases,
        "build_manual_query_entity",
        lambda text_value, *, mode, rate_value=None: (
            {
                "role": "Python Developer",
                "description": "Python developer",
                "stack": ["Python"],
                "rate_min": rate_value,
                "rate_max": rate_value,
            },
            {"role": "Python Developer"},
        ),
    )
    monkeypatch.setattr(entities.matching_use_cases, "find_active_specialist_for_manual_text", lambda engine_arg, text, *, own_bench_url=None: None)
    monkeypatch.setattr(entities.matching_use_cases, "find_active_vacancy_for_manual_text", lambda engine_arg, text: None)
    monkeypatch.setattr(entities.matching_use_cases, "list_active_vacancies_for_matching", lambda engine_arg: [vacancy_hit])
    monkeypatch.setattr(entities.matching_use_cases, "rank_vacancy_hits", lambda query_entity, hits: [])
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")

    result = entities.preview_manual_matches(engine, mode="bench", text_value="Python developer 2200", limit=10, rate=2200)
    section = result["sections"][0]

    assert result["mode"] == "bench"
    assert section["id"] == "vacancies"
    assert section["items"][0]["id"] == vacancy_hit["id"]
    assert section["items"][0]["score"] > 0


def test_preview_manual_matches_auto_switches_wrong_tab_to_known_vacancy(monkeypatch):
    engine = object()
    vacancy = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Manual QA",
        "stack": ["QA"],
        "grade": "Middle",
    }
    own_hit = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "Manual QA",
        "stack": ["QA"],
        "grade": "Middle",
        "sim": 0.74,
        "is_internal": True,
        "is_own_bench_source": True,
        "score_components": {"final_score": 0.74, "stack_overlap": ["qa"]},
    }

    monkeypatch.setattr(
        entities.matching_use_cases,
        "build_manual_query_entity",
        lambda text_value, *, mode, rate_value=None: ({"role": "Manual QA", "stack": ["QA"]}, {"role": "Manual QA"}),
    )
    monkeypatch.setattr(entities.matching_use_cases, "find_active_specialist_for_manual_text", lambda engine_arg, text, *, own_bench_url=None: None)
    monkeypatch.setattr(entities.matching_use_cases, "find_active_vacancy_for_manual_text", lambda engine_arg, text: vacancy)
    monkeypatch.setattr(entities.matching_use_cases, "list_stored_specialist_matches_for_vacancy", lambda engine_arg, vacancy_arg, *, limit, own_bench_url=None, source_scope=None: [own_hit] if source_scope != "partner" else [])
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")

    result = entities.preview_manual_matches(engine, mode="bench", text_value="Manual QA vacancy", limit=10)
    own_section = next(section for section in result["sections"] if section["id"] == "own")

    assert result["mode"] == "vacancy"
    assert own_section["items"][0]["id"] == own_hit["id"]


def test_preview_manual_matches_uses_imported_vacancy_id(monkeypatch):
    engine = object()
    imported = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Python Developer",
        "stack": ["Python"],
        "grade": "Middle",
    }
    own_hit = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "Python Developer",
        "stack": ["Python", "Django"],
        "grade": "Middle",
        "sim": 0.83,
        "is_internal": True,
        "is_own_bench_source": True,
        "score_components": {"final_score": 0.83, "stack_overlap": ["python"]},
    }

    monkeypatch.setattr(entities, "get_vacancy", lambda engine_arg, vacancy_id: imported if vacancy_id == imported["id"] else None)
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(
        entities.matching_use_cases,
        "list_stored_specialist_matches_for_vacancy",
        lambda engine_arg, vacancy_arg, *, limit, own_bench_url=None, source_scope=None: [own_hit] if source_scope != "partner" else [],
    )

    result = entities.preview_manual_matches(
        engine,
        mode="vacancy",
        text_value="Very long pasted vacancy text " * 40,
        limit=10,
        vacancy_id=imported["id"],
    )
    own_section = next(section for section in result["sections"] if section["id"] == "own")

    assert own_section["items"][0]["id"] == own_hit["id"]
    assert result["matched_profile"]


def test_preview_manual_matches_display_fallback_when_rank_empty(monkeypatch):
    engine = object()
    specialist = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "Python Developer",
        "stack": ["Python", "Django", "FastAPI"],
        "grade": "Middle",
        "is_own_bench_source": True,
    }

    monkeypatch.setattr(
        entities.matching_use_cases,
        "build_manual_query_entity",
        lambda text_value, *, mode, rate_value=None: (
            {"role": "Python Developer", "stack": ["Python", "Django"], "description": text_value},
            {"role": "Python Developer"},
        ),
    )
    monkeypatch.setattr(entities.matching_use_cases, "find_active_vacancy_for_manual_text", lambda engine_arg, text, **kwargs: None)
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(entities, "_quick_manual_specialist_pool", lambda *args, **kwargs: [specialist])
    monkeypatch.setattr(entities.matching_use_cases, "rank_specialist_hits", lambda query_entity, hits: ([], False))

    result = entities.preview_manual_matches(engine, mode="vacancy", text_value="Python Developer Django FastAPI", limit=10)
    own_section = next(section for section in result["sections"] if section["id"] == "own")

    assert own_section["items"]
    assert own_section["items"][0]["id"] == specialist["id"]
    assert own_section["items"][0]["score"] > 0


def test_preview_manual_matches_persists_ranked_hits_for_imported_vacancy(monkeypatch):
    engine = object()
    imported = {
        "id": "11111111-1111-1111-1111-111111111111",
        "role": "Python Developer",
        "stack": ["Python", "Django"],
        "grade": "Middle",
    }
    specialist = {
        "id": "22222222-2222-2222-2222-222222222222",
        "role": "Python Developer",
        "stack": ["Python", "Django"],
        "grade": "Middle",
        "is_own_bench_source": True,
    }
    upsert_calls = []

    monkeypatch.setattr(entities, "get_vacancy", lambda engine_arg, vacancy_id: imported if vacancy_id == imported["id"] else None)
    monkeypatch.setattr(entities, "_resolve_own_bench_url", lambda engine_arg: "own-url")
    monkeypatch.setattr(
        entities.matching_use_cases,
        "list_stored_specialist_matches_for_vacancy",
        lambda engine_arg, vacancy_arg, *, limit, own_bench_url=None, source_scope=None: [],
    )
    monkeypatch.setattr(entities, "_quick_manual_specialist_pool", lambda *args, **kwargs: [specialist])
    monkeypatch.setattr(
        entities.matching_use_cases,
        "upsert_matches",
        lambda engine_arg, vacancy_id, hits: upsert_calls.append((vacancy_id, [hit["id"] for hit in hits])),
    )

    result = entities.preview_manual_matches(
        engine,
        mode="vacancy",
        text_value="Python Developer Django",
        limit=10,
        vacancy_id=imported["id"],
    )
    own_section = next(section for section in result["sections"] if section["id"] == "own")

    assert upsert_calls == [(imported["id"], [specialist["id"]])]
    assert own_section["items"][0]["id"] == specialist["id"]
