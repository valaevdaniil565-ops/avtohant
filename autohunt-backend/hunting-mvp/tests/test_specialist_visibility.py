"""Карточка без ссылки на резюме не должна попадать в подбор.

На проде разовая зачистка базы размывалась: апсерт специалиста перезаписывает
статус на каждом повторном импорте, и за час девять скрытых записей вернулись в
активные. Поэтому правило проверяется при импорте, а не только скриптом.
"""

import pytest

from app.db import repo as repo_module
from app.services.specialist_quality import (
    COMPANY_ROW_REASON,
    NO_CV_REASON,
    has_cv_link,
    is_company_row,
    resolve_specialist_status,
    specialist_hide_reason,
)

SHEET_HEADER = (
    "External source kind: google_sheet\n"
    "External source URL: https://docs.google.com/spreadsheets/d/AAA/edit?gid=0#gid=0\n"
    "Row: 8\n"
)


def test_resume_field_counts_as_a_cv():
    text_blob = SHEET_HEADER + "Имя: Иван\nРезюме: https://disk.yandex.ru/i/abc\n"

    assert has_cv_link("", text_blob) is True
    assert specialist_hide_reason("", text_blob) is None


def test_link_to_the_source_sheet_is_not_a_cv():
    """Адрес таблицы есть у каждой строки, иначе правило не отсекало бы никого."""
    text_blob = SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n"

    assert has_cv_link("", text_blob) is False
    assert specialist_hide_reason("", text_blob) == NO_CV_REASON


def test_any_other_link_counts_as_a_cv():
    text_blob = SHEET_HEADER + "Имя: Иван\nПортфолио: https://bitrix24public.com/xyz\n"

    assert has_cv_link("", text_blob) is True


def test_company_row_is_not_a_person():
    text_blob = SHEET_HEADER + (
        "Стек: Backend, Frontend\n"
        "УСН: применяется с 2026 года\n"
        "Аутсорсинг, Аутстаффинг: Аутсорсинг\n"
        "https://drive.google.com/open?id=123\n"
    )

    assert is_company_row("", text_blob) is True
    assert specialist_hide_reason("", text_blob) == COMPANY_ROW_REASON


def test_a_person_from_an_outstaff_partner_is_still_a_person():
    """Слово «аутстаффинг» рядом с грейдом и ставкой — это условия работы человека."""
    text_blob = SHEET_HEADER + (
        "Имя: Иван\nГрейд: Middle\nСтавка: 2300\n"
        "Формат: аутстаффинг\nРезюме: https://disk.yandex.ru/i/abc\n"
    )

    assert is_company_row("", text_blob) is False
    assert specialist_hide_reason("", text_blob) is None


@pytest.mark.parametrize("status", ["hired", "hidden", "archived"])
def test_only_an_active_card_is_hidden(status):
    """«hired» несёт факт о человеке, а в доступном пуле его и так нет."""
    text_blob = SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n"

    assert resolve_specialist_status(status, "", text_blob) == status


def test_active_card_without_a_cv_becomes_hidden():
    text_blob = SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n"

    assert resolve_specialist_status("active", "", text_blob) == "hidden"


def test_the_rule_corrects_itself_when_a_cv_appears():
    """Как только резюме появилось, карточка снова активна: правило считается заново."""
    without_cv = SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n"
    with_cv = without_cv + "Резюме: https://disk.yandex.ru/i/abc\n"

    assert resolve_specialist_status("active", "", without_cv) == "hidden"
    assert resolve_specialist_status("active", "", with_cv) == "active"


class _CapturingConnection:
    def __init__(self, captured):
        self._captured = captured

    def execute(self, statement, params=None):
        if params is not None:
            self._captured.append(params)
        return _Result()


class _Result:
    @staticmethod
    def scalar_one():
        return "00000000-0000-0000-0000-000000000001"

    @staticmethod
    def fetchall():
        return []

    @staticmethod
    def scalar():
        return None

    @staticmethod
    def mappings():
        return _Result()

    @staticmethod
    def first():
        return None


class _FakeEngine:
    """Движок, который не пишет в базу, а запоминает параметры запросов."""

    def __init__(self):
        self.captured = []

    def begin(self):
        return _FakeTransaction(self.captured)

    def connect(self):
        return _FakeTransaction(self.captured)


class _FakeTransaction:
    def __init__(self, captured):
        self._captured = captured

    def __enter__(self):
        return _CapturingConnection(self._captured)

    def __exit__(self, *exc_info):
        return False


@pytest.fixture
def capturing_repo(monkeypatch):
    monkeypatch.setattr(repo_module, "ensure_specialist_extra_columns", lambda engine: None)
    monkeypatch.setattr(repo_module.Repo, "_role_entries", lambda self: [])
    engine = _FakeEngine()
    instance = repo_module.Repo.__new__(repo_module.Repo)
    instance.engine = engine
    return instance, engine


def _status_written(engine):
    for params in engine.captured:
        if isinstance(params, dict) and "status" in params:
            return params["status"]
    return None


def test_import_hides_a_specialist_without_a_cv(capturing_repo):
    instance, engine = capturing_repo
    item = {"role": "Python-разработчик", "grade": "Middle", "rate_min": 2000, "stack": ["Python"]}

    instance.upsert_specialist(item, SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n", None, "active")

    assert _status_written(engine) == "hidden"


def test_import_keeps_a_specialist_with_a_cv_active(capturing_repo):
    instance, engine = capturing_repo
    item = {"role": "Python-разработчик", "grade": "Middle", "rate_min": 2000, "stack": ["Python"]}
    raw = SHEET_HEADER + "Имя: Иван\nГрейд: Middle\nРезюме: https://disk.yandex.ru/i/abc\n"

    instance.upsert_specialist(item, raw, None, "active")

    assert _status_written(engine) == "active"


def test_import_rule_applies_to_a_partner_bench_too(capturing_repo):
    """У импорта из таблиц бенча стоит allow_incomplete=True, и прежнее правило
    про неполные карточки его не касалось."""
    instance, engine = capturing_repo
    item = {"role": "Python-разработчик", "grade": "Middle", "rate_min": 2000, "stack": ["Python"]}

    instance.upsert_specialist(
        item,
        SHEET_HEADER + "Имя: Иван\nГрейд: Middle\n",
        None,
        "active",
        allow_incomplete=True,
    )

    assert _status_written(engine) == "hidden"
