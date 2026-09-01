from app.services.specialist_quality import clean_person_name, looks_like_garbage_person_name
from app.use_cases.entities import _specialist_display_name, _vacancy_display_title
from app.use_cases.extraction import coerce_person_name


def test_section_headers_are_not_person_names():
    assert looks_like_garbage_person_name("Описание проекта")
    assert looks_like_garbage_person_name("Требования к кандидату")
    assert looks_like_garbage_person_name("SELECT name FROM users")
    assert not looks_like_garbage_person_name("Иван Иванов")
    assert clean_person_name("Требования:") is None
    assert clean_person_name("Мария Петрова") == "Мария Петрова"


def test_requirements_header_is_not_mapped_to_name():
    fields = {"name": "Требования к кандидату", "role": "Python Developer"}
    raw = "Требования к кандидату:\nPython 3\nFastAPI"
    assert coerce_person_name(fields, raw, role="Python Developer") is None


def test_vacancy_display_title_falls_back_to_role_and_chat():
    assert _vacancy_display_title({"company": "Acme Corp"}) == "Acme Corp"
    assert _vacancy_display_title({"company": "", "canonical_role": "Python Developer"}) == "Python Developer"
    assert _vacancy_display_title({"company": "", "original_text": "Company: Acme Corp\nPython Dev"}) == "Acme Corp"
    assert _vacancy_display_title({"company": "", "role": "QA Engineer", "chat_title": "HR Channel"}) == "QA Engineer"


def test_specialist_display_name_rejects_garbage():
    item = {
        "source_meta": {"source_person_name": "Описание проекта"},
        "role": "Java Developer",
    }
    assert _specialist_display_name(item) == "—"
