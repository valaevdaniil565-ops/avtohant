"""Роль из живого заголовка должна находиться в словаре, а не превращаться в Unknown.

Реальные посты пишут роль в произвольном порядке слов, на двух языках и с грейдом
в той же строке: «1С-разработчик», «ML-инженер», «Data Engineer S в Наполеон ИТ».
"""

import pytest

from app.services.role_catalog import get_default_role_dictionary, map_role


@pytest.fixture(scope="module")
def entries():
    return get_default_role_dictionary()


def _canonical(entries, role, *, description="", stack=None):
    return map_role(entries, role=role, description=description, stack=stack or []).get("canonical_role")


@pytest.mark.parametrize(
    "role",
    ["1С-разработчик", "1С разработчик", "разработчик 1С", "программист 1С"],
)
def test_word_order_and_hyphen_do_not_break_mapping(entries, role):
    assert _canonical(entries, role) == "Разработчик 1С", role


@pytest.mark.parametrize(
    "role",
    ["ML-инженер", "ML инженер", "ML Engineer", "AI-инженер", "AI Engineer", "ИИ-инженер"],
)
def test_role_word_language_does_not_matter(entries, role):
    """«инженер» и «engineer» — одно слово, поэтому обе формы находят один алиас."""
    assert _canonical(entries, role) == "AI-инженер", role


@pytest.mark.parametrize(
    "role",
    ["Frontend", "Frontend-разработчик", "Frontend разработчик", "FE Developer"],
)
def test_generic_frontend_does_not_become_vue(entries, role):
    """Слово «frontend» принадлежит общей записи, а не Vue с приоритетом «Низкий»."""
    assert _canonical(entries, role) == "Frontend-разработчик (общий)", role


def test_technology_specific_frontend_still_wins(entries):
    assert _canonical(entries, "React Developer") == "React-разработчик"
    assert _canonical(entries, "Vue Developer") == "Vue-разработчик"
    assert _canonical(entries, "Angular-разработчик") == "Angular-разработчик"


@pytest.mark.parametrize("role", ["React.js", "React", "reactjs"])
def test_js_suffix_is_equivalent_to_bare_name(entries, role):
    assert _canonical(entries, role) == "React-разработчик", role


@pytest.mark.parametrize(
    "role",
    ["Senior Архитектор", "Архитектор", "Архитектор/Senior на аутстаф", "Архитектор решений"],
)
def test_grade_and_engagement_noise_are_stripped(entries, role):
    assert _canonical(entries, role) == "Архитектор ПО", role


@pytest.mark.parametrize(
    "role",
    ["Data Engineer", "Дата-инженер", "инженер данных", "Data Engineer S в Наполеон ИТ"],
)
def test_data_engineer_maps_to_the_data_entry(entries, role):
    """Компания в хвосте заголовка и сокращение грейда не должны ломать роль."""
    assert _canonical(entries, role) == "Data/DWH-аналитик", role


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Разработчик для Android", "Android-разработчик"),
        ("Разработчик на Java", "Java-разработчик"),
        ("Аналитик по 1С", "Аналитик 1С"),
    ],
)
def test_preposition_does_not_hide_the_technology(entries, role, expected):
    """Предлог роль не меняет: «Разработчик для Android» — это Android-разработчик."""
    assert _canonical(entries, role) == expected, role


@pytest.mark.parametrize(
    "role",
    [
        "Инженер в проектировании",
        "Специалист в проектировании",
        "Аналитик в банковской сфере",
        "Инженер по качеству в строительстве",
    ],
)
def test_meaningful_role_tail_is_not_treated_as_noise(entries, role):
    """Хвост режем только как последнюю попытку, поэтому «проектирование» и «банковская
    сфера» не должны превращать роль в одинокое «Инженер» или «Аналитик»."""
    mapping = map_role(entries, role=role, description="", stack=[])

    assert mapping.get("canonical_role") is None, role
    assert mapping.get("role_mapped") is False, role


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Проектный менеджер", "Руководитель проектов"),
        ("менеджер проекта", "Руководитель проектов"),
        ("Продуктовый аналитик", "Продуктовый аналитик"),
        ("Product Analyst", "Продуктовый аналитик"),
        ("Scrum-мастер", "Scrum-мастер"),
        ("Scrum Master", "Scrum-мастер"),
    ],
)
def test_added_dictionary_entries_are_reachable(entries, role, expected):
    assert _canonical(entries, role) == expected, role


@pytest.mark.parametrize("role", ["Senior", "Middle", "разработчик", "инженер", "специалист"])
def test_role_word_alone_is_not_a_role(entries, role):
    """Одно служебное слово не должно притягивать случайную запись словаря."""
    assert _canonical(entries, role) is None, role


def test_distinct_roles_are_not_merged(entries):
    """Совпадение по набору слов не должно склеивать разные профессии."""
    assert _canonical(entries, "Аналитик данных") == "Data/DWH-аналитик"
    assert _canonical(entries, "Системный аналитик") == "Системный аналитик"
    assert _canonical(entries, "Бизнес-аналитик") == "Бизнес-аналитик"
    assert _canonical(entries, "Java-разработчик") == "Java-разработчик"
    assert _canonical(entries, "Python Developer") == "Python-разработчик"
    assert _canonical(entries, "AI Engineer") == "AI-инженер"
    assert _canonical(entries, "LLM-инженер") == "AI-инженер"
