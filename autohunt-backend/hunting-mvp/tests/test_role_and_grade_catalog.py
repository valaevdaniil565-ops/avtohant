from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import get_default_role_dictionary, map_role


def test_role_catalog_maps_qa_manual_with_separator():
    mapped = map_role(
        get_default_role_dictionary(),
        role="",
        description="Primary stack: QA - manual",
        stack=[],
    )

    assert mapped["role_mapped"] is True
    assert mapped["canonical_role"]
    assert "QA" in mapped["canonical_role"]


def test_role_catalog_prefers_exact_table_role_over_cv_context():
    mapped = map_role(
        get_default_role_dictionary(),
        role="Manual",
        description="В тексте CV также встречается системный аналитик",
        stack=["Manual"],
    )

    assert mapped["role_mapped"] is True
    assert "QA" in mapped["canonical_role"]


def test_role_catalog_does_not_map_system_analyst_by_api_word_only():
    mapped = map_role(
        get_default_role_dictionary(),
        role="",
        description="Requirements: backend API testing, Postman, logs, client-server applications",
        stack=["API", "Postman"],
    )

    assert mapped["role_mapped"] is False


def test_role_catalog_does_not_map_business_analyst_by_requirements_word_only():
    mapped = map_role(
        get_default_role_dictionary(),
        role="",
        description="Requirements: React, TypeScript, UI components, CSS",
        stack=["React", "TypeScript"],
    )

    assert mapped["role_mapped"] is False


def test_role_catalog_does_not_map_python_developer_by_python_stack_only():
    mapped = map_role(
        get_default_role_dictionary(),
        role="",
        description="Data analyst with SQL dashboards and Python scripts",
        stack=["SQL", "Python", "Power BI"],
    )

    assert mapped["role_mapped"] is True
    assert "Python" not in str(mapped["canonical_role"])


def test_role_catalog_maps_qa_fullstack_with_xunit_to_automation_qa():
    mapped = map_role(
        get_default_role_dictionary(),
        role="ID 454 QA Fullstack на C# Senior",
        description="Опыт реализации автотестов с использованием xUnit, C#, тест-кейсы, тест-аналитика",
        stack=["C#", "xUnit"],
    )

    assert mapped["role_mapped"] is True
    assert mapped["role_dictionary_id"] == "ROLE-002"


def test_role_catalog_does_not_map_generic_qa_to_manual_without_manual_signal():
    mapped = map_role(
        get_default_role_dictionary(),
        role="QA Engineer",
        description="Regression testing, API checks, SQL logs",
        stack=["API", "SQL"],
    )

    assert mapped["role_dictionary_id"] != "ROLE-001"


def test_role_catalog_does_not_map_typescript_frontend_to_angular_without_angular_signal():
    mapped = map_role(
        get_default_role_dictionary(),
        role="Frontend Developer",
        description="React, TypeScript, UI components",
        stack=["React", "TypeScript"],
    )

    assert mapped["role_dictionary_id"] != "ROLE-011"


def test_role_catalog_disambiguates_duplicate_alias_by_description_keywords():
    entries = [
        {
            "id": "java-developer",
            "label": "Java-разработчик",
            "group": "Backend",
            "aliases": ["developer", "java", "spring"],
            "specialty_number": 10,
        },
        {
            "id": "frontend-developer",
            "label": "Frontend-разработчик",
            "group": "Frontend",
            "aliases": ["developer", "react", "vue"],
            "specialty_number": 11,
        },
    ]

    mapped = map_role(
        entries,
        role="Developer",
        description="Нужен разработчик для UI: React, Vue, компоненты, SPA.",
        stack=["React", "Vue"],
    )

    assert mapped["role_mapped"] is True
    assert mapped["role_dictionary_id"] == "frontend-developer"
    assert mapped["role_alias"] == "developer"


def test_role_catalog_does_not_map_sentence_like_role_by_inner_alias():
    mapped = map_role(
        get_default_role_dictionary(),
        role="SAP EDI / SAP Application Support Specialist / IT Support Engineer with EDI focus",
        description="",
        stack=[],
    )

    assert mapped["role_mapped"] is False


def test_role_catalog_still_maps_short_alias_role():
    mapped = map_role(
        get_default_role_dictionary(),
        role="DevOps",
        description="",
        stack=[],
    )

    assert mapped["role_mapped"] is True
    assert mapped["canonical_role"] == "DevOps"


def test_map_role_never_returns_raw_unmapped_text_as_canonical():
    mapped = map_role(
        get_default_role_dictionary(),
        role="Коллеги, срочно нужен человек на банк",
        description="",
        stack=[],
    )

    assert mapped["role_mapped"] is False
    assert mapped["canonical_role"] is None


def test_apply_dictionary_role_uses_only_catalog_label():
    from app.services.role_catalog import apply_dictionary_role

    mapped = apply_dictionary_role(
        get_default_role_dictionary(),
        role="Java Developer",
        description="Ищем Java разработчика Spring Boot",
        stack=["Java", "Spring"],
    )

    assert mapped["role_mapped"] is True
    assert mapped["role"] == "Java-разработчик"
    assert mapped["canonical_role"] == "Java-разработчик"


def test_apply_dictionary_role_rejects_unknown_role():
    from app.services.role_catalog import apply_dictionary_role

    mapped = apply_dictionary_role(
        get_default_role_dictionary(),
        role="Главный по чату",
        description="привет коллеги",
        stack=[],
    )

    assert mapped["role_mapped"] is False
    assert mapped["role"] == "Unknown"
    assert mapped["canonical_role"] is None


def test_saved_role_dictionary_is_not_merged_with_defaults(monkeypatch):
    from app.services import role_catalog

    monkeypatch.setattr(role_catalog, "get_setting", lambda engine, key: '[{"id":"custom-1","label":"Кастомная роль","aliases":["custom role"]}]')

    loaded = role_catalog.load_role_dictionary(object())
    labels = {str(entry.get("label")) for entry in loaded}

    assert labels == {"Кастомная роль"}
    assert "DevOps" not in labels


def test_extraction_binds_vacancy_role_to_dictionary():
    from app.use_cases.extraction import coerce_vacancy_role

    role = coerce_vacancy_role(
        "Java Developer",
        stack=["Java", "Spring Boot"],
        raw_unit_text="Ищем Java Developer, Spring Boot, Middle",
        company="ITFB",
    )

    assert role == "Java-разработчик"


def test_grade_catalog_allows_only_product_grades():
    assert normalize_grade("Middle+") == "Middle+"
    assert normalize_grade("Senior-") == "Senior-"
    assert normalize_grade("Lead") == "Lead"
    assert normalize_grade("Architect") is None
    assert normalize_grade("Principal") is None


def test_map_role_rejects_experience_and_too_short_labels():
    for role in ("6 лет", "ИИ", "AI"):
        mapped = map_role(get_default_role_dictionary(), role=role, description="", stack=[])
        assert mapped["role_mapped"] is False
        assert mapped["canonical_role"] is None


def test_map_role_maps_qa_tester_heading_with_trailing_colon():
    mapped = map_role(
        get_default_role_dictionary(),
        role="Тестировщик (QA):",
        description="",
        stack=[],
    )

    assert mapped["role_mapped"] is True
    assert mapped["canonical_role"]
    assert "QA" in mapped["canonical_role"]
    assert not mapped["canonical_role"].endswith(":")
