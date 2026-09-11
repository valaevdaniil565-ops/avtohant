"""Неуказанный грейд — неизвестность, а не несовпадение.

Источники вроде Талантикса грейд не отдают вовсе, и такие специалисты раньше
исчезали из выдачи ещё до скоринга.
"""

from app.use_cases.matching import rank_specialist_hit

VACANCY = {"role": "Python Developer", "stack": ["Python"], "grade": "Senior", "rate_min": 2500}


def _specialist(**overrides):
    base = {
        "id": "spec-1",
        "role": "Python Developer",
        "stack": ["Python"],
        "grade": "Senior",
        "rate_min": 2100,
        "sim": 0.70,
        "is_internal": False,
    }
    base.update(overrides)
    return base


def test_specialist_without_grade_stays_in_results_with_a_penalty():
    ranked = rank_specialist_hit(VACANCY, _specialist(grade=None))

    assert ranked is not None
    assert ranked["score_components"]["grade_score"] == 0.5


def test_specialist_with_matching_grade_scores_higher_than_one_without():
    with_grade = rank_specialist_hit(VACANCY, _specialist())
    without_grade = rank_specialist_hit(VACANCY, _specialist(grade=None))

    assert with_grade is not None and without_grade is not None
    assert with_grade["score_components"]["grade_score"] == 1.0
    assert with_grade["sim"] > without_grade["sim"]


def test_vacancy_without_grade_does_not_reject_everyone():
    """Вакансия без грейда раньше отбраковывала всех кандидатов подряд."""
    vacancy = dict(VACANCY)
    vacancy.pop("grade")

    ranked = rank_specialist_hit(vacancy, _specialist())

    assert ranked is not None
    assert ranked["score_components"]["grade_score"] == 0.5


def test_neighbouring_grade_passes_with_a_reduced_score():
    ranked = rank_specialist_hit(VACANCY, _specialist(grade="Senior-"))

    assert ranked is not None
    assert 0.0 < ranked["score_components"]["grade_score"] < 1.0


def test_far_grade_is_still_a_real_mismatch():
    """Junior на Senior-вакансию — несовпадение, а не неизвестность."""
    assert rank_specialist_hit(VACANCY, _specialist(grade="Junior")) is None


def test_strict_grade_requirement_still_rejects_a_wrong_grade():
    vacancy = dict(VACANCY, role="Python Developer строго Senior")

    assert rank_specialist_hit(vacancy, _specialist(grade="Middle")) is None


def test_strict_grade_requirement_does_not_reject_an_unknown_grade():
    """Строгое требование не должно выбрасывать кандидата за отсутствие данных:
    решение по нему принимает человек, а не фильтр."""
    vacancy = dict(VACANCY, role="Python Developer строго Senior")

    assert rank_specialist_hit(vacancy, _specialist(grade=None)) is not None


def test_unrecognized_grade_value_is_treated_as_unknown():
    """Мусор в поле грейда — это отсутствие данных, а не совпадение."""
    ranked = rank_specialist_hit(VACANCY, _specialist(grade="не указан"))

    assert ranked is not None
    assert ranked["score_components"]["grade_score"] == 0.5
