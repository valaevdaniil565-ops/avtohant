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
