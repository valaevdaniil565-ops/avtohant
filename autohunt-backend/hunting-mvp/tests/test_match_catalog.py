from app.services.match_catalog import detect_primary_catalog_profile
<<<<<<< HEAD
from app.use_cases.matching import _stack_match_details, build_manual_query_entity, rank_specialist_hit
=======
from app.use_cases.entities import _clean_text as clean_entity_text, _score_explanation
from app.use_cases.matching import (
    _manual_lookup_is_confident,
    _manual_lookup_normalize,
    _manual_lookup_similarity,
    _stack_match_details,
    build_manual_query_entity,
    rank_specialist_hit,
    rank_vacancy_hit,
)
>>>>>>> gitlab-backend/master


def test_detect_primary_catalog_profile_for_performance_testing():
    profile = detect_primary_catalog_profile("РќР°РіСЂСѓР·РѕС‡РЅРѕРµ С‚РµСЃС‚РёСЂРѕРІР°РЅРёРµ, JMeter, Oracle, PostgreSQL")
    assert profile is not None
    assert profile["id"] == "profile_13"


<<<<<<< HEAD
=======
def test_detect_primary_catalog_profile_ignores_generic_backend_only():
    profile = detect_primary_catalog_profile("Backend developer, REST API, PostgreSQL")
    assert profile is None


def test_detect_primary_catalog_profile_requires_specific_backend_stack():
    profile = detect_primary_catalog_profile("Python backend developer, FastAPI, Django, PostgreSQL")
    assert profile is not None
    assert profile["id"] == "profile_4"


>>>>>>> gitlab-backend/master
def test_build_manual_query_entity_uses_legacy_fallback_for_designer():
    _, profile = build_manual_query_entity("РќСѓР¶РµРЅ РґРёР·Р°Р№РЅРµСЂ UX/UI, Figma", mode="vacancy")
    assert profile is not None
    assert profile["id"] == "designer"


<<<<<<< HEAD
=======
def test_cyrillic_manual_text_is_not_treated_as_mojibake():
    normalized = _manual_lookup_normalize("Роль: Системный аналитик, интеграции SAP")

    assert clean_entity_text("Системный аналитик") == "Системный аналитик"
    assert "системный" in normalized
    assert "аналитик" in normalized
    assert "sap" in normalized


def test_stored_match_score_explanation_does_not_show_empty_component_breakdown():
    explanation = _score_explanation({
        "sim": 0.74,
        "score_components": {
            "stored_match_score": 0.74,
            "rate_score": 1.0,
            "stack_overlap": [],
        },
    })

    assert "сохранённое совпадение" in explanation
    assert "Ставка 100%" in explanation
    assert "роль 0%" not in explanation


>>>>>>> gitlab-backend/master
def test_catalog_profiles_require_exact_same_direction_in_main_matching():
    details = _stack_match_details(
        {"role": "AQA Python", "stack": ["Python", "Pytest", "Selenium"]},
        {"role": "AQA Java", "stack": ["Java", "JUnit", "Selenium"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert details["required_catalog"] != details["candidate_catalog"]
    assert details["passes"] is False


def test_catalog_profiles_pass_for_same_exact_profile():
    details = _stack_match_details(
        {"role": "Python backend developer", "stack": ["Python", "FastAPI", "PostgreSQL"]},
        {"role": "Python Developer", "stack": ["Python", "Redis", "FastAPI"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert details["required_catalog"] == details["candidate_catalog"]
    assert details["passes"] is True


def test_role_title_has_priority_over_stack_only_catalog_guess():
    details = _stack_match_details(
        {"role": "AQA Python", "stack": ["Python", "Kafka", "Airflow", "Spark"]},
        {"role": "Data Engineer", "stack": ["Python", "Kafka", "Airflow", "Spark"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert details["required_catalog"] == "profile_11"
    assert details["candidate_catalog"] == "profile_17"
    assert details["passes"] is False


def test_same_catalog_without_real_stack_overlap_does_not_pass():
    details = _stack_match_details(
        {"role": "Data engineer", "stack": ["Python", "Kafka", "Airflow", "Spark"]},
        {"role": "Data engineer", "stack": ["Oracle", "Informatica", "PowerCenter"]},
        required_kind="VACANCY",
        candidate_kind="BENCH",
    )
    assert details["passes"] is False


<<<<<<< HEAD
=======
def test_manual_lookup_recognizes_vacancy_fragment_from_stored_text():
    pasted = """
    Требования:
    Опыт в UX/UI от 6 лет, обязательно как продуктовый дизайнер
    Отличное знание Pixso/Figma: Components, Variants, Styles, Auto Layout
    Опыт в agile и финтехе
    """
    stored = """
    Вакансия: продуктовый дизайнер.
    Требования: опыт в UX/UI от 6 лет, Pixso/Figma, Components, Variants, Styles, Auto Layout.
    Важно: опыт в agile и финтехе, работа с продуктовыми командами.
    """

    score, overlap = _manual_lookup_similarity(pasted, stored)

    assert _manual_lookup_is_confident(score, overlap, pasted)


>>>>>>> gitlab-backend/master
def test_incompatible_work_format_rejects_match():
    ranked = rank_specialist_hit(
        {
            "role": "Python developer",
            "stack": ["Python", "FastAPI"],
            "grade": "Senior",
            "location": "Удаленно",
            "description": "Формат работы: удаленно",
        },
        {
            "id": "spec-1",
            "role": "Python developer",
            "stack": ["Python", "FastAPI"],
            "grade": "Senior",
            "location": "Москва",
            "description": "Только офис",
            "sim": 0.9,
        },
    )
    assert ranked is None
<<<<<<< HEAD
=======


def test_mandatory_vacancy_location_rejects_other_city_specialist():
    ranked = rank_specialist_hit(
        {
            "role": "Python developer",
            "stack": ["Python", "FastAPI"],
            "grade": "Senior",
            "rate_min": 3000,
            "rate_max": 3000,
            "location": "Москва",
            "description": "Обязательная локация: Москва, офис.",
        },
        {
            "id": "spec-spb",
            "role": "Python developer",
            "stack": ["Python", "FastAPI"],
            "grade": "Senior",
            "rate_min": 2500,
            "rate_max": 2500,
            "location": "Санкт-Петербург",
            "description": "Офис.",
            "sim": 0.95,
        },
    )

    assert ranked is None


def test_specialist_rate_above_vacancy_budget_rejects_match():
    ranked = rank_specialist_hit(
        {
            "role": "QA Engineer",
            "stack": ["Manual", "SQL", "API"],
            "grade": "Middle",
            "rate_min": 1200,
            "rate_max": 1200,
        },
        {
            "id": "spec-expensive",
            "role": "QA Engineer",
            "stack": ["Manual", "SQL", "API"],
            "grade": "Middle",
            "rate_min": 1350,
            "rate_max": 1350,
            "sim": 0.95,
        },
    )
    assert ranked is None


def test_reverse_match_rejects_vacancy_below_specialist_rate():
    ranked = rank_vacancy_hit(
        {
            "id": "spec-expensive",
            "role": "QA Engineer",
            "stack": ["Manual", "SQL", "API"],
            "grade": "Middle",
            "rate_min": 1350,
            "rate_max": 1350,
        },
        {
            "id": "vac-low-budget",
            "role": "QA Engineer",
            "stack": ["Manual", "SQL", "API"],
            "grade": "Middle",
            "rate_min": 1200,
            "rate_max": 1200,
            "sim": 0.95,
        },
    )
    assert ranked is None
>>>>>>> gitlab-backend/master
