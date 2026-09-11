from app.use_cases.matching import _match_display_score_components


def test_python_stack_overlap_is_visible_and_scored():
    vacancy = {
        "role": "Python-разработчик",
        "stack": ["Python", "PostgreSQL", "Redis", "Kafka", "Docker"],
        "grade": "Middle-",
        "location": "",
    }
    specialist = {
        "role": "Backend-разработчик (общий)",
        "stack": ["Python", "Django", "DRF", "FastAPI", "Java", "Spring"],
        "grade": "Middle",
        "location": "",
        "semantic_sim": 0.861,
    }

    components = _match_display_score_components(vacancy, specialist, stored_score=0.861)

    overlap = [str(token).lower() for token in (components.get("stack_overlap") or [])]
    assert any("python" in token for token in overlap)
    assert components["stack_score"] > 0
    assert components["primary_score"] >= 0.9
    assert components["primary_score"] != 0.861
    assert components["final_score"] == 0.861
    assert components["required_family"] == "python"
    assert components["candidate_family"] == "python"
    assert "family:" not in " ".join(overlap)
