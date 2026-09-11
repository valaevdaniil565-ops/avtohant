"""В таблицах бенча роль пишут как перечисление технологий плюс слой.

На проде из-за этого 77 специалистов получили роль «External source kind:
google_sheet»: точного алиаса для «Python, Django Backend» в словаре нет, а по
одному имени технологии словарь искать не должен, иначе «python» из описания
подменял бы роль.
"""

import pytest

from app.services.role_catalog import get_default_role_dictionary, map_role


@pytest.fixture(scope="module")
def entries():
    return get_default_role_dictionary()


def _canonical(entries, role):
    return map_role(entries, role=role).get("canonical_role")


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Python Backend", "Python-разработчик"),
        ("Java Backend", "Java-разработчик"),
        ("Golang Backend", "Golang-разработчик"),
        ("PHP Backend", "PHP-разработчик"),
        ("React.js Frontend", "React-разработчик"),
        ("Vue.js Frontend", "Vue-разработчик"),
        ("Angular Frontend", "Angular-разработчик"),
        ("Flutter Frontend", "Flutter-разработчик"),
    ],
)
def test_layer_word_does_not_hide_the_technology(entries, role, expected):
    assert _canonical(entries, role) == expected, role


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Python, Django Backend", "Python-разработчик"),
        ("PHP Laravel Backend", "PHP-разработчик"),
        ("Laravel, PHP Backend", "PHP-разработчик"),
        ("Laravel, YII Backend", "PHP-разработчик"),
        ("Laravel, Yii, Symfony Backend", "PHP-разработчик"),
        ("Node.js, Nest.js Backend", "Node.js-разработчик"),
        ("Vue.js, Nuxt.js Frontend", "Vue-разработчик"),
        ("React.js, React Native Frontend", "React-разработчик"),
    ],
)
def test_list_of_technologies_of_one_entry_maps_to_that_entry(entries, role, expected):
    assert _canonical(entries, role) == expected, role


@pytest.mark.parametrize(
    "role",
    ["Angular, React.js Frontend", "Vue.js, React.js Frontend"],
)
def test_technologies_from_different_entries_map_to_the_layer(entries, role):
    """Выбрать одну технологию нельзя, но слой роль называет прямо."""
    assert _canonical(entries, role) == "Frontend-разработчик (общий)", role


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Frontend", "Frontend-разработчик (общий)"),
        ("Backend", "Backend-разработчик (общий)"),
        ("Frontend-разработчик", "Frontend-разработчик (общий)"),
    ],
)
def test_bare_layer_is_still_a_role(entries, role, expected):
    """Слой отбрасывается только если рядом есть технология."""
    assert _canonical(entries, role) == expected, role


@pytest.mark.parametrize(
    "role",
    ["Backend-разработчик (общий)", "Frontend-разработчик (общий)"],
)
def test_generic_layer_roles_do_not_collapse_into_each_other(entries, role):
    """После отбрасывания слоя осталось бы одно слово «общий», одинаковое у обеих
    записей: на проде это уводило семь бэкендеров во фронтенд."""
    assert _canonical(entries, role) == role, role


@pytest.mark.parametrize(
    ("cyrillic", "latin"),
    [
        ("С# Developer", "C# Developer"),
        ("С# Backend", "C# Backend"),
        ("С++ разработчик", "C++ разработчик"),
        ("Аngular Frontend", "Angular Frontend"),
    ],
)
def test_cyrillic_and_latin_spelling_of_a_technology_are_the_same_role(entries, cyrillic, latin):
    """В таблице бенча «С#» набрано русской «С». Словарь роль не узнавал, и
    42 специалиста на проде получали роль из случайного соседнего поля."""
    expected = _canonical(entries, latin)

    assert expected is not None, latin
    assert _canonical(entries, cyrillic) == expected, cyrillic


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Разработчик 1С", "Разработчик 1С"),
        ("1С-разработчик", "Разработчик 1С"),
        ("Аналитик 1С", "Аналитик 1С"),
    ],
)
def test_digit_next_to_cyrillic_is_not_latinized(entries, role, expected):
    """«1с» не должно превратиться в «1c»: это платформа 1С, а не латиница."""
    assert _canonical(entries, role) == expected, role


def test_grade_suffix_survives_latinization(entries):
    """«Мидл+» — грейд: плюс не должен включать перевод в латиницу."""
    assert _canonical(entries, "Мидл+ Python-разработчик") == "Python-разработчик"


@pytest.mark.parametrize(
    "role",
    ["Fullstack Developer", "Full Stack Developer", "Fullstack", "фулстак", "full-stack"],
)
def test_fullstack_is_a_role_of_its_own(entries, role):
    assert _canonical(entries, role) == "Fullstack-разработчик", role


def test_technologies_from_different_entries_plus_fullstack_become_fullstack(entries):
    assert _canonical(entries, "Node.js, Vue.js Fullstack") == "Fullstack-разработчик"


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        ("Java Fullstack", "Java-разработчик"),
        ("1С-Битрикс FullStack", "PHP-разработчик"),
    ],
)
def test_a_named_technology_wins_over_the_layer(entries, role, expected):
    """Слой — это уточнение: если технология названа, роль определяет она."""
    assert _canonical(entries, role) == expected, role


def test_bitrix_is_php_and_not_1c(entries):
    """1С-Битрикс — это CMS на PHP, а не платформа 1С."""
    assert _canonical(entries, "1С-Битрикс Backend") == "PHP-разработчик"
    assert _canonical(entries, "1С - Битрикс Backend") == "PHP-разработчик"


def test_plain_1c_is_still_the_1c_role(entries):
    """Добавленный алиас Битрикса не должен уводить чистую 1С в PHP."""
    assert _canonical(entries, "Разработчик 1С") == "Разработчик 1С"
    assert _canonical(entries, "1С-разработчик") == "Разработчик 1С"


@pytest.mark.parametrize(
    "role",
    [
        "Backend, Frontend, DevOps / SRE, Аналитика (BA / SA)",
        "Ищем разработчика в команду, стек обсуждается на интервью",
    ],
)
def test_a_service_list_does_not_become_a_role(entries, role):
    """Строка партнёрской таблицы перечисляет услуги компании, а не роль человека."""
    assert map_role(entries, role=role).get("role_mapped") is not True, role


def test_a_single_technology_name_still_needs_an_exact_alias(entries):
    """Защита от подмены роли случайным словом из описания должна остаться."""
    role = "Ищем человека, который писал на python и знает django"

    assert map_role(entries, role=role).get("role_mapped") is not True


@pytest.mark.parametrize(
    "role",
    [
        "LLM Engineer",
        "RAG Engineer",
        "Prompt Engineer",
        "LangChain, RAG, LLM",
        "Python, PyTorch, LangChain",
    ],
)
def test_ai_stack_and_titles_map_to_ai_engineer(entries, role):
    assert _canonical(entries, role) == "AI-инженер", role


def test_python_backend_is_not_swallowed_by_ai_engineer(entries):
    assert _canonical(entries, "Python Developer") == "Python-разработчик"
    assert _canonical(entries, "Python, Django Backend") == "Python-разработчик"
    assert _canonical(entries, "Python Backend") == "Python-разработчик"


@pytest.mark.parametrize(
    "role",
    [
        "Kafka, PostgreSQL, Microservices",
        "Spring, Kafka, PostgreSQL",
        "postgres kafka microservices",
    ],
)
def test_shared_infra_stack_is_not_java(entries, role):
    """Общий инфрак стек не должен делать из питониста/аналитика Java-разработчика."""
    mapped = map_role(entries, role=role)
    assert mapped.get("canonical_role") != "Java-разработчик", role
    if "spring" not in role.casefold():
        assert mapped.get("role_mapped") is not True, role
