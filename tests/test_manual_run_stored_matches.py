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
        lambda text_value, *, mode, rate_value=None: ({"role": "Python Developer", "stack": ["Python"]}, {"role": "Python Developer"}),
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
    assert own_section["items"][0]["id"] == own_hit["id"]
    assert own_section["items"][0]["source_bucket"] == "own"
