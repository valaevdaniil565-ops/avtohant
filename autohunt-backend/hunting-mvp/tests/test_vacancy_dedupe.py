from app.use_cases.entities import _dedupe_vacancies_by_requirements


def test_dedupe_vacancies_keeps_highest_rate_for_same_requirements():
    low_rate = {
        "id": "low",
        "role": "Java Developer",
        "canonical_role": "Java Developer",
        "grade": "Middle",
        "location": "Remote",
        "stack": ["Java", "Spring"],
        "description": "Java Spring project requirements",
        "rate_max": 1800,
    }
    high_rate = {
        **low_rate,
        "id": "high",
        "rate_max": 2400,
    }

    result = _dedupe_vacancies_by_requirements([low_rate, high_rate])

    assert [item["id"] for item in result] == ["high"]
