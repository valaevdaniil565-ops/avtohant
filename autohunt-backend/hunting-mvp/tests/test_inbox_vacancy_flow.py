"""Тестовый Telegram-источник: вакансия из него должна попадать во вкладку «Новые»."""

from datetime import datetime, timedelta, timezone

import pytest

from app.services.role_catalog import (
    _normalize_text,
    _stem_normalized_text,
    get_default_role_dictionary,
    map_role,
)
from app.use_cases import entities, extraction as extraction_use_cases, imports as import_use_cases
from backend.app.api.schemas import TelegramImportResponse


TEST_SOURCE_CHANNEL_ID = -1009900112233
TEST_SOURCE_TITLE = "Matcher Test Inbox"
TEST_SOURCE_MESSAGE_URL = "https://t.me/matcher_test_inbox/101"
TEST_SOURCE_TEXT = (
    "Ищем Python-разработчика, Middle\n"
    "Ставка: 3200 руб/час\n"
    "Локация: Remote\n"
    "Стек: Python, FastAPI, PostgreSQL\n"
    "Описание: разработка внутреннего сервиса,長 проект."
)


class _FakeRepo:
    def __init__(self):
        self.vacancies: list[dict] = []

    def upsert_vacancy(self, item, raw_text, embedding, status):
        vacancy_id = f"vacancy-{len(self.vacancies) + 1}"
        self.vacancies.append({**item, "id": vacancy_id, "original_text": raw_text, "status": status})
        return vacancy_id, True

    def upsert_specialist(self, *args, **kwargs):  # pragma: no cover - вакансионный тест
        raise AssertionError("Тестовый источник не должен создавать специалистов")


class _FakeOllama:
    def generate(self, *args, **kwargs):
        return ""

    def embed(self, text_value):
        return None


@pytest.fixture()
def import_env(monkeypatch):
    """Отрезаем только доступ к БД, сам пайплайн импорта остаётся настоящим."""
    role_entries = get_default_role_dictionary()
    monkeypatch.setattr(import_use_cases, "load_partner_company_names", lambda engine: [])
    monkeypatch.setattr(import_use_cases, "load_role_dictionary", lambda engine: role_entries)
    monkeypatch.setattr(import_use_cases, "_resolve_own_bench_url", lambda engine: None)
    monkeypatch.setattr(import_use_cases, "upsert_partner_company_mentions", lambda *args, **kwargs: None)
    monkeypatch.setattr(import_use_cases.source_trace_use_cases, "insert_source", lambda *args, **kwargs: None)
    return {"engine": object(), "repo": _FakeRepo(), "ollama": _FakeOllama()}


def _import_test_source(env, *, pipeline_stage=None, raw_text=TEST_SOURCE_TEXT):
    payload = {
        "channel_id": TEST_SOURCE_CHANNEL_ID,
        "message_id": 101,
        "chat_title": TEST_SOURCE_TITLE,
        "sender_name": "matcher-test",
        "message_url": TEST_SOURCE_MESSAGE_URL,
        "message_date": datetime.now(timezone.utc).isoformat(),
        "raw_text": raw_text,
        "source_kind": "vacancy",
        "fetch_external_links": False,
    }
    if pipeline_stage is not None:
        payload["pipeline_stage"] = pipeline_stage
    return import_use_cases.process_telegram_import(
        "telegram_test_inbox_source",
        engine=env["engine"],
        repo=env["repo"],
        ollama=env["ollama"],
        source_fetcher=None,
        payload=payload,
    )


def test_test_source_vacancy_lands_in_inbox(import_env):
    summary = _import_test_source(import_env, pipeline_stage="inbox")

    assert summary.vacancies == 1
    stored = import_env["repo"].vacancies[0]
    assert stored["pipeline_stage"] == "inbox"
    assert stored["role"] == "Python-разработчик"


def test_declined_russian_role_is_mapped_to_dictionary():
    entries = get_default_role_dictionary()

    for raw_role, expected in (
        ("Python-разработчика", "Python-разработчик"),
        ("системного аналитика", "Системный аналитик"),
        ("бизнес-аналитика", "Бизнес-аналитик"),
        ("тестировщика", "Тестировщик (QA): ручное тестирование"),
    ):
        mapping = map_role(entries, role=raw_role, description=raw_role, stack=[])
        assert mapping["canonical_role"] == expected, raw_role
        assert mapping["specialty_number"]


def test_vacancy_with_unknown_role_is_not_dropped_as_noise(import_env):
    raw_text = (
        "Требуется специалист на проект Camunda BPM\n"
        "Ставка: 2800 руб/час\n"
        "Требования: опыт настройки процессов, интеграции REST\n"
        "Формат: удалённо, занятость полная"
    )

    summary = _import_test_source(import_env, pipeline_stage="inbox", raw_text=raw_text)

    assert summary.skipped == 0
    assert summary.vacancies == 1
    assert import_env["repo"].vacancies[0]["pipeline_stage"] == "inbox"


def test_real_noise_post_is_still_skipped(import_env):
    raw_text = "Коллеги, дайте реакцию если актуально. Всем спасибо!"

    summary = _import_test_source(import_env, pipeline_stage="inbox", raw_text=raw_text)

    assert summary.vacancies == 0
    assert import_env["repo"].vacancies == []


@pytest.mark.parametrize(
    "raw_text",
    [
        "Ищем рекомендации по курсам для аналитиков. Формат: онлайн обучение.",
        "Ищем спикера: Python, формат встречи онлайн, бюджет мероприятия обсуждается.",
        "Нужен совет по проекту: какой стек Python выбрать? Требования пока собираем.",
        "Кто работает с Camunda? Поделитесь опытом, требования к железу интересуют.",
        "Ищем спикера Python на митап, бюджет: 1000, формат онлайн.",
    ],
)
def test_chatter_without_order_evidence_is_not_imported(import_env, raw_text):
    summary = _import_test_source(import_env, pipeline_stage="inbox", raw_text=raw_text)

    assert import_env["repo"].vacancies == []
    assert summary.vacancies == 0


@pytest.mark.parametrize(
    "raw_role",
    [
        "Developer Backend C#",
        "C# Developer",
        ".NET Developer",
        "Backend-разработчик C#",
    ],
)
def test_dotnet_roles_are_mapped_from_short_tech_names(raw_role):
    """«C#» и «.NET» короче порога для алиасов, но однозначно указывают на роль."""
    entries = get_default_role_dictionary()

    mapping = map_role(entries, role=raw_role, description=raw_role, stack=[])

    assert mapping["canonical_role"] == ".NET-разработчик", raw_role
    assert mapping["specialty_number"]


def test_short_tech_alias_does_not_override_a_known_role():
    entries = get_default_role_dictionary()

    mapping = map_role(
        entries,
        role="Python-разработчик",
        description="Интеграция с сервисами на .NET и C#, стек проекта Python/FastAPI",
        stack=["Python", "FastAPI", ".NET"],
    )

    assert mapping["canonical_role"] == "Python-разработчик"


def test_manual_qa_is_not_classified_as_automation():
    """«Ручное тестирование» в тексте — это ручная роль, а не признак автотестов."""
    entries = get_default_role_dictionary()

    manual = map_role(
        entries,
        role="Ручной тестировщик Senior в БКС",
        description="Умение проводить аудит проектов, требующих ручное тестирование",
        stack=["Postman", "SQL"],
    )
    assert manual["canonical_role"] == "Тестировщик (QA): ручное тестирование"

    automation = map_role(
        entries,
        role="Тестировщик QA на автотесты",
        description="Автотесты на Selenium и pytest, поддержка CI",
        stack=["Selenium", "pytest"],
    )
    assert automation["canonical_role"] == "Тестировщик (QA): автотестирование"


def test_real_channel_post_with_english_header_gets_a_dictionary_role(import_env):
    """Пост из «ДИЭНЭЙ»: роль в заголовке по-английски, ставка отдельной строкой."""
    raw_text = (
        "⚡️Developer Backend C# ⚡️\n\n"
        "Локация: РФ\n"
        "Рейт: 2100\n\n"
        "🔴Проект: сервис «ролевая модель», интеграция в существующие приложения\n\n"
        "🔴Стек:\n"
        "•  Backend: C#, .NET 8, Dapper.\n"
        "•  Базы данных: MS SQL Server, PostgreSQL.\n"
        "•  Инфраструктура: Linux/Windows сервера, Docker."
    )

    summary = _import_test_source(import_env, pipeline_stage="inbox", raw_text=raw_text)

    assert summary.vacancies == 1
    stored = import_env["repo"].vacancies[0]
    assert stored["role"] == ".NET-разработчик"
    assert stored["pipeline_stage"] == "inbox"


def test_stemmer_does_not_merge_different_dictionary_roles():
    entries = get_default_role_dictionary()
    stemmed_labels = [_stem_normalized_text(_normalize_text(entry["label"])) for entry in entries]

    assert len(set(stemmed_labels)) == len(stemmed_labels)


def test_stemmer_creates_no_new_alias_collisions_across_roles():
    """Стемминг не должен склеивать алиасы разных ролей, которые до него различались."""
    entries = get_default_role_dictionary()
    by_stem: dict[str, set[tuple[int, str]]] = {}
    for index, entry in enumerate(entries):
        for value in [entry["label"], *(entry.get("aliases") or [])]:
            normalized = _normalize_text(value)
            if not normalized:
                continue
            stem = _stem_normalized_text(normalized)
            by_stem.setdefault(stem, set()).add((index, normalized))

    new_collisions = {
        stem: values
        for stem, values in by_stem.items()
        if len({index for index, _ in values}) > 1 and len({normalized for _, normalized in values}) > 1
    }

    assert new_collisions == {}


def test_vacancy_without_rate_but_with_order_words_is_kept(import_env):
    raw_text = (
        "Нужен специалист на проект Camunda BPM, грейд Senior\n"
        "Заказчик: крупный банк, аутстафф\n"
        "Требования: настройка процессов, интеграции REST"
    )

    summary = _import_test_source(import_env, pipeline_stage="inbox", raw_text=raw_text)

    assert summary.vacancies == 1
    assert import_env["repo"].vacancies[0]["pipeline_stage"] == "inbox"


@pytest.mark.parametrize(
    "text_value, is_rate",
    [
        ("Ставка: 2800 руб/час", True),
        ("3200 ₽/ч", True),
        ("250 000 ₽ в месяц", True),
        ("Ставка: $50/час", True),
        ("rate: €80/h", True),
        ("Вилка 180 000 - 250 000", True),
        ("ЗП: 200 000 руб.", True),
        ("оплата 250к", True),
        ("оклад 180 000 ₽", True),
        ("compensation: 3000 USD", True),
        ("Бюджет мероприятия: 1000", False),
        ("Обсуждаем курс Python, rate 1000, формат онлайн", False),
        ("Нужно 5 разработчиков", False),
        ("Номер потребности: П2026-1094", False),
    ],
)
def test_work_rate_detection(text_value, is_rate):
    assert bool(extraction_use_cases._VACANCY_WORK_RATE_RE.search(text_value)) is is_rate


def test_reconcile_keeps_unknown_role_vacancy_with_rate():
    from backend.app.api.routes import admin

    raw_text = (
        "Требуется специалист на проект Camunda BPM\n"
        "Ставка: 2800 руб/час\n"
        "Требования: настройка процессов, интеграции REST"
    )

    closed, reason = admin._looks_closed_vacancy(raw_text, {}, None, role="Unknown", description=raw_text)
    junk_closed, _ = admin._looks_closed_vacancy(
        "Коллеги, дайте реакцию если актуально",
        {},
        None,
        role="Unknown",
        description="",
    )

    assert closed is False, reason
    assert junk_closed is True


def test_stemmer_does_not_map_unrelated_roles():
    entries = get_default_role_dictionary()

    for raw_role in ("курьера", "водителя", "бухгалтера", "повара"):
        mapping = map_role(entries, role=raw_role, description=raw_role, stack=[])
        assert mapping["canonical_role"] is None, raw_role


def test_telegram_source_defaults_to_inbox_without_explicit_stage(import_env):
    summary = _import_test_source(import_env)

    assert summary.vacancies == 1
    assert import_env["repo"].vacancies[0]["pipeline_stage"] == "inbox"


def test_explicit_funnel_stage_skips_inbox(import_env):
    _import_test_source(import_env, pipeline_stage="funnel")

    assert import_env["repo"].vacancies[0]["pipeline_stage"] == "funnel"


def test_inbox_vacancy_survives_display_and_dictionary_filters(import_env):
    _import_test_source(import_env, pipeline_stage="inbox")
    stored = import_env["repo"].vacancies[0]
    row = {
        **stored,
        "canonical_role": None,
        "role_mapped": False,
        "specialty_number": None,
        "chat_title": TEST_SOURCE_TITLE,
        "source_meta": {"source_url": TEST_SOURCE_MESSAGE_URL, "source_kind": "vacancy"},
    }

    displayed = entities._normalize_vacancy_role_for_display(row)
    action = entities._vacancy_dictionary_action(
        row,
        {"role_mapped": False, "canonical_role": None, "specialty_number": None},
    )

    assert displayed is not None
    assert displayed["role"]
    assert action == "keep"


def test_inbox_scope_query_selects_only_inbox_rows():
    inbox_sql = entities._vacancy_list_select_sql("inbox")
    funnel_sql = entities._vacancy_list_select_sql("funnel")

    assert "= 'inbox'" in inbox_sql
    assert "<> 'inbox'" in funnel_sql


class _FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return self._rows

    def first(self):
        return self._rows[0] if self._rows else None

    def scalar_one(self):
        return len(self._rows)

    @property
    def rowcount(self):
        return len(self._rows)


class _FakeEngine:
    """Отдаёт заранее заданные строки на первый SELECT и ничего — на остальные.

    Локально нет Postgres, поэтому семантика самого SQL не проверяется:
    тест фиксирует запросы и параметры, с которыми код идёт в базу.
    """

    def __init__(self, rows):
        self._pending = [rows]
        self.statements: list[str] = []
        self.params: list[dict] = []

    def begin(self):
        engine = self

        class _Ctx:
            def __enter__(self):
                return engine

            def __exit__(self, exc_type, exc, traceback):
                return False

        return _Ctx()

    def execute(self, statement, params=None):
        self.statements.append(str(statement))
        self.params.append(dict(params or {}))
        rows = self._pending.pop(0) if self._pending else []
        return _FakeResult(rows)


def test_channel_message_is_imported_into_inbox_and_read_back(import_env, monkeypatch):
    from backend.app.api.routes import admin

    message_row = {
        "channel_id": TEST_SOURCE_CHANNEL_ID,
        "message_id": 101,
        "chat_title": TEST_SOURCE_TITLE,
        "sender_id": None,
        "sender_name": "matcher-test",
        "message_date": datetime.now(timezone.utc).isoformat(),
        "edited_at": None,
        "message_url": TEST_SOURCE_MESSAGE_URL,
        "raw_text": TEST_SOURCE_TEXT,
        "raw_entities": None,
        "attachment_path": None,
        "attachment_type": None,
        "channel_username": "matcher_test_inbox",
        "source_kind": "vacancy",
    }
    import_engine = _FakeEngine([message_row])
    repo = import_env["repo"]

    monkeypatch.setattr(admin, "get_engine", lambda: import_engine)
    monkeypatch.setattr(admin, "get_repo", lambda: repo)
    monkeypatch.setattr(admin, "get_ollama_client", lambda: import_env["ollama"])
    monkeypatch.setattr(admin, "get_source_fetcher", lambda: None)
    monkeypatch.setattr(admin, "_activate_known_vacancy_channels", lambda engine: 1)
    monkeypatch.setattr(admin, "write_audit_event", lambda *args, **kwargs: None)

    response = admin.import_telegram_vacancies(limit=10, include_existing=False, pipeline_stage="inbox")

    assert response.imported_vacancies == 1
    stored = repo.vacancies[0]
    assert stored["pipeline_stage"] == "inbox"
    assert "FROM tg_messages_raw raw" in import_engine.statements[0]
    assert "ch.is_active = TRUE" in import_engine.statements[0]

    read_engine = _FakeEngine(
        [
            {
                "id": stored["id"],
                "role": stored["role"],
                "stack": stored.get("stack") or [],
                "grade": stored.get("grade"),
                "company": stored.get("company"),
                "description": stored.get("description"),
                "original_text": stored["original_text"],
                "pipeline_stage": "inbox",
                "status": "active",
                "source_meta": {"source_url": TEST_SOURCE_MESSAGE_URL, "source_kind": "vacancy"},
            }
        ]
    )
    monkeypatch.setattr(entities, "ensure_vacancy_extra_columns", lambda engine: None)
    monkeypatch.setattr(entities, "restore_dictionary_hidden_active_vacancies", lambda engine: 0)
    monkeypatch.setattr(entities, "load_role_dictionary", lambda engine: get_default_role_dictionary())

    items = entities.list_vacancies(read_engine, limit=50, offset=0, pipeline_stage="inbox")

    assert [item["id"] for item in items] == [stored["id"]]
    assert items[0]["role"] == "Python-разработчик"
    assert "= 'inbox'" in read_engine.statements[0]
    assert read_engine.params[0]["limit"] == 50


def test_vacancy_load_keeps_fresh_imports_in_inbox(monkeypatch):
    from backend.app.api.routes import admin

    engine = object()
    now = datetime.now(timezone.utc)
    rows = [
        {"id": "yesterday", "pipeline_stage": "inbox", "created_at": now - timedelta(days=1)},
    ]
    calls: list[str] = []

    def fake_import(limit, include_existing, pipeline_stage):
        calls.append(f"import:{pipeline_stage}")
        rows.append({"id": "fresh", "pipeline_stage": pipeline_stage, "created_at": datetime.now(timezone.utc)})
        return TelegramImportResponse(status="ok", selected_messages=20, imported_vacancies=1)

    def fake_promote(target_engine, *, older_than=None):
        calls.append("promote")
        promoted = 0
        for row in rows:
            if row["pipeline_stage"] != "inbox":
                continue
            if older_than is not None and row["created_at"] >= older_than:
                continue
            row["pipeline_stage"] = "funnel"
            promoted += 1
        return {"promoted": promoted}

    monkeypatch.setattr(admin, "_ensure_default_telegram_vacancy_channels", lambda target_engine: {
        "configured": 25,
        "ensured": 24,
        "errors": ["https://t.me/+abc: database is locked"],
    })
    monkeypatch.setattr(admin, "_run_async_compatible", lambda value: value)
    monkeypatch.setattr(admin, "_run_complete_telegram_backfill", lambda **kwargs: {"channels": 10, "saved_messages": 40})
    monkeypatch.setattr(admin, "import_telegram_vacancies", fake_import)
    monkeypatch.setattr(admin, "promote_inbox_vacancies", fake_promote)
    monkeypatch.setattr(admin, "reconcile_vacancy_statuses", lambda **kwargs: type("R", (), {"closed_vacancies": 0})())
    monkeypatch.setattr(admin, "hide_unmapped_vacancies", lambda target_engine: {"hidden": 0})
    monkeypatch.setattr(admin, "reactivate_table_specialists", lambda target_engine: {"restored": 0})
    monkeypatch.setattr(admin, "hide_specialists_without_cv", lambda target_engine: {"hidden": 0})
    monkeypatch.setattr(admin, "write_audit_event", lambda *args, **kwargs: None)

    result = admin._run_telegram_vacancy_load_now(engine, limit=100, rebuild_matching=False)

    assert calls == ["import:inbox", "promote"]
    assert result["promoted_inbox_vacancies"] == 1
    assert [row["id"] for row in rows if row["pipeline_stage"] == "inbox"] == ["fresh"]
    assert admin._telegram_vacancy_load_blocker(result) is None
