from __future__ import annotations

from backend.app.api.routes import admin


def test_specialist_coverage_adds_best_match_for_uncovered_specialist(monkeypatch):
    vacancies = [{"id": "vacancy-1"}, {"id": "vacancy-2"}]
    specialists = [{"id": "specialist-covered"}, {"id": "specialist-missing"}]
    match_rows = [
        {
            "vacancy_id": "vacancy-1",
            "specialist_id": "specialist-covered",
            "score": 0.93,
            "rank": 1,
        }
    ]

    def fake_rank_vacancy_hits(specialist, vacancy_hits):
        if specialist["id"] == "specialist-missing":
            return [{"id": "vacancy-2", "sim": 0.76}]
        return []

    monkeypatch.setattr(admin.matching_use_cases, "rank_vacancy_hits", fake_rank_vacancy_hits)

    appended = admin._append_best_specialist_coverage_matches(
        vacancies=vacancies,
        specialists=specialists,
        match_rows=match_rows,
    )

    assert appended == 1
    assert match_rows[-1] == {
        "vacancy_id": "vacancy-2",
        "specialist_id": "specialist-missing",
        "score": 0.76,
        "rank": 9000,
    }


def test_specialist_coverage_does_not_duplicate_existing_pairs(monkeypatch):
    vacancies = [{"id": "vacancy-1"}]
    specialists = [{"id": "specialist-1"}]
    match_rows = [
        {
            "vacancy_id": "vacancy-1",
            "specialist_id": "specialist-1",
            "score": 0.9,
            "rank": 1,
        }
    ]

    monkeypatch.setattr(
        admin.matching_use_cases,
        "rank_vacancy_hits",
        lambda specialist, vacancy_hits: [{"id": "vacancy-1", "sim": 0.7}],
    )

    appended = admin._append_best_specialist_coverage_matches(
        vacancies=vacancies,
        specialists=specialists,
        match_rows=match_rows,
    )

    assert appended == 0
    assert len(match_rows) == 1
