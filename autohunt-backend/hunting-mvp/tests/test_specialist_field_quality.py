"""В карточке специалиста не должно быть мусора вместо имени и грейда.

Грейд раньше искался поиском подстроки, поэтому «SSR» (технология React) давал
Senior, а «June 2026» — Junior. Имя брали из любой короткой строки с большой
буквы, поэтому специалистов звали «Москва» и «Свободен».
"""

import pytest

from app.services.grade_catalog import normalize_grade
from app.use_cases.extraction import build_structured_specialist_item, coerce_person_name


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("Middle", "Middle"),
        ("middle+", "Middle+"),
        ("Middle-", "Middle-"),
        ("Senior", "Senior"),
        ("sr", "Senior"),
        ("джун", "Junior"),
        ("тимлид", "Lead"),
        ("team lead", "Lead"),
        ("tech lead", "Lead"),
        ("Мидл, почти синьор", "Middle"),
        ("Middle/Senior", "Middle"),
        ("mid-level", "Middle"),
    ],
)
def test_real_grades_are_still_recognized(value, expected):
    assert normalize_grade(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "SSR",
        "React SSR",
        "June 2026",
        "консолидация отчётности",
        "Present",
        "Absent",
        "usr",
        "не указан",
        "нет данных",
        "уточняется у менеджера",
        "опыт 5 лет",
        "-",
        "",
    ],
)
def test_garbage_is_not_mistaken_for_a_grade(value):
    assert normalize_grade(value) is None


@pytest.mark.parametrize(
    "raw",
    [
        "Аутстафф\nСтек: Python\nГрейд: Middle",
        "Москва\nСтек: Java\nГрейд: Senior",
        "Свободен\nСтек: Go\nГрейд: Middle",
        "Удалённо\nСтек: Go\nГрейд: Middle",
    ],
)
def test_single_capitalized_word_is_not_a_person_name(raw):
    assert coerce_person_name({}, raw) is None


@pytest.mark.parametrize(
    "raw",
    [
        "Имя: Описание проекта\nСтек: Python\nГрейд: Middle",
        "Column 1: Требования к кандидату\nСтек: Java\nГрейд: Senior",
        "Описание проекта\nСтек: Go\nГрейд: Middle",
        "Требования к кандидату\nСтек: React\nГрейд: Middle",
    ],
)
def test_section_headers_are_not_person_names(raw):
    assert coerce_person_name({}, raw) is None


def test_requirements_header_is_not_mapped_to_name():
    from app.integrations.mcp_source_fetcher.normalizers import _canonical_header

    assert _canonical_header("Требования к кандидату") == "requirements"
    assert _canonical_header("Описание проекта") == "description"
    assert _canonical_header("ФИО кандидата") == "name"
    assert _canonical_header("Имя") == "name"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Иван Петров\nСтек: Python", "Иван Петров"),
        ("Кирилл З.\nСтек: React", "Кирилл З."),
        ("Имя: Анна Смирнова\nСтек: Java", "Анна Смирнова"),
    ],
)
def test_real_names_are_still_extracted(raw, expected):
    assert coerce_person_name({}, raw) == expected


@pytest.mark.parametrize(
    "value",
    ["Описание проекта", "Требования к кандидату", "Обязанности", "Стек технологий", "бенч", "Наш бенч"],
)
def test_looks_like_garbage_person_name_rejects_section_headers(value):
    from app.services.specialist_quality import looks_like_garbage_person_name

    assert looks_like_garbage_person_name(value) is True


def test_looks_like_garbage_person_name_keeps_real_names():
    from app.services.specialist_quality import looks_like_garbage_person_name

    assert looks_like_garbage_person_name("Иван Петров") is False
    assert looks_like_garbage_person_name("Кирилл З.") is False


def test_card_stores_a_recognized_grade_instead_of_raw_text():
    item = build_structured_specialist_item(
        {"role": "Python Developer", "stack": ["Python"], "grade": "уточняется у менеджера"},
        "Стек: Python",
    )

    assert item["grade"] is None


def test_card_normalizes_a_grade_written_in_words():
    item = build_structured_specialist_item(
        {"role": "Python Developer", "stack": ["Python"], "grade": "Мидл, почти синьор"},
        "Стек: Python",
    )

    assert item["grade"] == "Middle"


def test_fallback_specialist_keeps_labeled_name():
    from app.pipeline import build_fallback_specialist_item, preprocess_for_llm

    item = build_fallback_specialist_item(
        preprocess_for_llm("Имя: Анна Смирнова\nРоль: Python Developer\nСтек: Python, Django\nГрейд: Middle")
    )

    assert item["name"] == "Анна Смирнова"
    assert item["role"] == "Python-разработчик"


def test_import_source_meta_persists_extracted_specialist_name():
    from app.use_cases.imports import _specialist_source_meta_with_name

    meta = _specialist_source_meta_with_name(
        {"structured_fields": {"name": "бенч"}, "row_map": {"Column 1": "бенч"}},
        {"name": "Ростислав В.", "role": "Тестировщик (QA): ручное тестирование"},
    )

    assert meta["source_person_name"] == "Ростислав В."
    assert meta["structured_fields"]["name"] == "Ростислав В."


def test_technology_in_the_grade_field_does_not_become_a_grade():
    """SSR — это server-side rendering, а не Senior."""
    item = build_structured_specialist_item(
        {"role": "React Developer", "stack": ["React"], "grade": "SSR"},
        "Стек: React",
    )

    assert item["grade"] is None
