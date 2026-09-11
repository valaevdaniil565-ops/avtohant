<<<<<<< HEAD
from app.services.own_specialists import (
    _build_registry_identity_key,
    _build_registry_source_meta,
    _extract_registry_specialist_name,
    _resolve_registry_specialist_name,
)
=======
import pytest

from app.services.app_settings import OWN_BENCH_DEFAULT_URL, OWN_BENCH_LEGACY_PUBLIC_URL
from app.services.own_specialists import (
    _build_registry_identity_key,
    _build_registry_source_meta,
    _embed_registry_specialist_payload,
    _extract_registry_resume_url,
    _extract_registry_specialist_name,
    _extract_registry_specialist_payload,
    _ground_registry_payload_in_row,
    _is_suspicious_partial_registry_fetch,
    _is_registry_row_hidden,
    _is_registry_specialist_candidate,
    _resolve_registry_specialist_name,
    _role_hint_from_registry_metadata,
)
from app.services.availability import resolve_specialist_is_available
from app.pipeline import preprocess_for_llm
>>>>>>> gitlab-backend/master


def test_extract_registry_specialist_name_from_named_column():
    raw_text = (
        "Имя: Иван Иванов\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert _extract_registry_specialist_name(raw_text) == "Иван Иванов"


def test_extract_registry_specialist_name_returns_dash_without_name_column():
    raw_text = (
        "Роль: Python Developer\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert _extract_registry_specialist_name(raw_text) == "-"


<<<<<<< HEAD
=======
def test_registry_row_hidden_uses_status_cell_not_resume_text():
    sheet_row = (
        "Column 1: бенч\n"
        "Имя: Владимир К.\n"
        "Специализация: Java\n"
        "CV: https://disk.360.yandex.ru/i/Tk71d3322ZNrYg"
    )
    resume_dump = (
        sheet_row
        + "\n---\n"
        "В архиве проекта настраивал remove/skip для логов.\n"
        "Не использовать старый стенд."
    )

    assert _is_registry_row_hidden(resume_dump, {"name": "Владимир К.", "role": "Java"}) is False
    assert _is_registry_row_hidden("Имя: Владимир К.\nСтатус: скрыт\n", {"status": "скрыт"}) is True


def test_own_bench_name_ignores_sheet_bucket_column():
    raw_text = (
        "Entity type hint: BENCH\n"
        "Имя: Ростислав В.\n"
        "Роль: Manual\n"
        "Стек: Manual, QA Engineer\n"
        "Грейд: Middle\n"
        "Ставка: 1600"
    )
    grounded = _ground_registry_payload_in_row(
        {"name": "бенч", "role": "Manual"},
        metadata={"row_map": {"Column 1": "бенч", "Имя": "Ростислав В."}, "structured_fields": {"name": "бенч"}},
        raw_text=raw_text,
        resume_url="https://disk.360.yandex.ru/i/NqQwuET4mFaa_w",
    )

    assert grounded["name"] == "Ростислав В."
    assert _resolve_registry_specialist_name(raw_text, grounded) == "Ростислав В."


>>>>>>> gitlab-backend/master
def test_build_registry_source_meta_uses_specialist_name_instead_of_index():
    meta = _build_registry_source_meta(
        {"registry_key": "abc", "locator": "row:17"},
        source_url="https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g",
        locator="row:17",
        specialist_name="Иван Иванов",
    )

    assert meta["manager_name"] == "-"
    assert meta["source_index"] == "17"
    assert meta["source_person_name"] == "Иван Иванов"
<<<<<<< HEAD
    assert meta["source_display"] == (
        "Менеджер: -; "
        "Ссылка на файл: https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g; "
=======
    assert meta["bench_origin"] == "own"
    assert meta["source_display"] == (
        "Менеджер: -; "
        "Ссылка на файл: https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g; "
        "Строка: 17; "
>>>>>>> gitlab-backend/master
        "Специалист: Иван Иванов"
    )


<<<<<<< HEAD
def test_resolve_registry_specialist_name_uses_payload_name_when_text_has_no_name():
=======
def test_resolve_registry_specialist_name_uses_payload_name_only_when_grounded_in_text():
    raw_text = (
        "React Марк Б. Middle+ 5.1 лет опыта\n"
        "Стек: React, TypeScript\n"
        "Ставка: 1500"
    )

    assert _resolve_registry_specialist_name(
        raw_text,
        {"name": "Марк Б.", "role": "React Developer"},
    ) == "Марк Б."


def test_resolve_registry_specialist_name_ignores_ungrounded_payload_name():
>>>>>>> gitlab-backend/master
    raw_text = (
        "Роль: Python Developer\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert _resolve_registry_specialist_name(
        raw_text,
        {"name": "Иван Иванов", "role": "Python Developer"},
<<<<<<< HEAD
    ) == "Иван Иванов"
=======
    ) == "-"
>>>>>>> gitlab-backend/master


def test_resolve_registry_specialist_name_ignores_payload_role_like_name():
    raw_text = (
        "Роль: Python Developer\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert _resolve_registry_specialist_name(
        raw_text,
        {"name": "Python Developer", "role": "Python Developer"},
    ) == "-"


<<<<<<< HEAD
=======
def test_registry_candidate_rejects_ungrounded_phantom_row():
    raw_text = (
        "Роль: Python Developer\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert not _is_registry_specialist_candidate(
        raw_text,
        {"name": "Марина Б.", "role": "Python Developer", "stack": ["Python", "FastAPI"]},
    )


def test_registry_candidate_accepts_grounded_person_row():
    raw_text = (
        "Имя: Дарья И.\n"
        "Роль: UX / UI\n"
        "Стек: Figma, UX, UI\n"
        "Ставка: 2500"
    )

    assert _is_registry_specialist_candidate(
        raw_text,
        {"name": "Дарья И.", "role": "UX / UI", "stack": ["Figma", "UX", "UI"]},
    )


def test_registry_payload_is_grounded_in_table_row_metadata():
    raw_text = (
        "Имя: Алексей С.\n"
        "Стек: CA\n"
        "Грейд: Middle+\n"
        "Локация: Россия, Тверь\n"
        "Ставка: 2200\n"
        "CV: https://disk.360.yandex.ru/i/example"
    )
    metadata = {
        "row_map": {
            "name": "Алексей С.",
            "stack": "CA",
            "grade": "Middle+",
            "location": "Россия, Тверь",
            "rate": "2200",
            "resume_url": "https://disk.360.yandex.ru/i/example",
        },
        "structured_fields": {
            "name": "Алексей С.",
            "role": "Системный аналитик",
            "grade": "Middle+",
            "rate_min": 2200,
            "resume_url": "https://disk.360.yandex.ru/i/example",
        },
    }

    grounded = _ground_registry_payload_in_row(
        {"name": "не тот специалист", "role": "Unknown", "stack": [], "grade": None},
        metadata=metadata,
        raw_text=raw_text,
        resume_url="",
    )

    assert grounded["name"] == "Алексей С."
    assert grounded["role"] == "Системный аналитик"
    assert grounded["grade"] == "Middle+"
    assert grounded["rate_min"] == 2200
    assert grounded["rate_max"] == 2200
    assert grounded["resume_url"] == "https://disk.360.yandex.ru/i/example"


def test_registry_payload_reads_actual_russian_sheet_headers():
    metadata = {
        "source_url": "https://disk.360.yandex.ru/i/table",
        "row_map": {
            "\u0418\u043c\u044f": "\u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421.",
            "\u0421\u0442\u0435\u043a": "CA",
            "\u0413\u0440\u0435\u0439\u0434": "Middle+",
            "\u041b\u043e\u043a\u0430\u0446\u0438\u044f": "\u0420\u043e\u0441\u0441\u0438\u044f, \u0422\u0432\u0435\u0440\u044c",
            "\u0421\u0442\u0430\u0432\u043a\u0430": "2200",
            "\u0428\u0442\u0430\u0442/\u041f\u0430\u0440\u0442\u043d\u0451\u0440\u043a\u0430": "\u0428\u0442\u0430\u0442",
            "CV": "https://disk.360.yandex.ru/i/cv-alexey",
        },
    }
    raw_text = (
        "\u0418\u043c\u044f: \u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421.\n"
        "\u0421\u0442\u0435\u043a: CA\n"
        "\u0413\u0440\u0435\u0439\u0434: Middle+\n"
        "\u041b\u043e\u043a\u0430\u0446\u0438\u044f: \u0420\u043e\u0441\u0441\u0438\u044f, \u0422\u0432\u0435\u0440\u044c\n"
        "\u0421\u0442\u0430\u0432\u043a\u0430: 2200\n"
        "CV: https://disk.360.yandex.ru/i/cv-alexey"
    )

    grounded = _ground_registry_payload_in_row(
        {"name": "wrong", "role": "Unknown", "stack": [], "grade": None},
        metadata=metadata,
        raw_text=raw_text,
        resume_url="",
    )

    assert grounded["name"] == "\u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421."
    assert grounded["role"] == "CA"
    assert grounded["stack"] == ["CA"]
    assert grounded["grade"] == "Middle+"
    assert grounded["location"] == "\u0420\u043e\u0441\u0441\u0438\u044f, \u0422\u0432\u0435\u0440\u044c"
    assert grounded["rate_min"] == 2200
    assert grounded["rate_max"] == 2200
    assert grounded["resume_url"] == "https://disk.360.yandex.ru/i/cv-alexey"
    assert grounded["table_row_summary"].startswith("\u0418\u043c\u044f: \u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421.;")
    assert _resolve_registry_specialist_name(raw_text, grounded) == "\u0410\u043b\u0435\u043a\u0441\u0435\u0439 \u0421."


def test_registry_resume_url_prefers_row_cv_over_table_source_url():
    metadata = {
        "source_url": "https://disk.360.yandex.ru/i/table",
        "row_map": {
            "\u0418\u043c\u044f": "\u0414\u0430\u043d\u0438\u0438\u043b \u041a.",
            "\u0421\u0442\u0435\u043a": "Java",
            "\u0421\u0441\u044b\u043b\u043a\u0430 \u043d\u0430 CV": "https://disk.360.yandex.ru/i/java-cv",
        },
    }

    assert _extract_registry_resume_url(metadata, "") == "https://disk.360.yandex.ru/i/java-cv"
    assert _role_hint_from_registry_metadata(metadata) == "Java"


>>>>>>> gitlab-backend/master
def test_registry_identity_key_is_stable_when_locator_changes():
    raw_text = (
        "Имя: Иван Иванов\n"
        "Роль: Дизайнер\n"
        "Стек: Figma, Sketch\n"
        "Портфолио: https://example.com/portfolio"
    )
    payload = {
        "name": "Иван Иванов",
        "role": "Дизайнер",
        "stack": ["Figma", "Sketch"],
    }

    key_a = _build_registry_identity_key(
        "https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g",
        raw_text,
        payload,
        "Лист1:18",
    )
    key_b = _build_registry_identity_key(
        "https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g",
        raw_text,
        payload,
        "Лист1:42",
    )

    assert key_a == key_b


def test_registry_identity_key_changes_for_different_specialists():
    source_url = "https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g"

    key_a = _build_registry_identity_key(
        source_url,
        "Имя: Иван Иванов\nРоль: Дизайнер\nСтек: Figma",
        {"name": "Иван Иванов", "role": "Дизайнер", "stack": ["Figma"]},
        "Лист1:18",
    )
    key_b = _build_registry_identity_key(
        source_url,
        "Имя: Мария Петрова\nРоль: Дизайнер\nСтек: Figma",
        {"name": "Мария Петрова", "role": "Дизайнер", "stack": ["Figma"]},
        "Лист1:19",
    )

    assert key_a != key_b
<<<<<<< HEAD
=======


def test_registry_identity_key_treats_editor_and_public_own_bench_url_as_same():
    raw_text = (
        "Имя: Иван Иванов\n"
        "Роль: Дизайнер\n"
        "Стек: Figma\n"
        "Резюме: https://disk.360.yandex.ru/i/cv-ivan"
    )
    payload = {
        "name": "Иван Иванов",
        "role": "Дизайнер",
        "stack": ["Figma"],
        "resume_url": "https://disk.360.yandex.ru/i/cv-ivan",
    }

    key_public = _build_registry_identity_key(
        OWN_BENCH_LEGACY_PUBLIC_URL,
        raw_text,
        payload,
        "Лист1:18",
    )
    key_editor = _build_registry_identity_key(
        OWN_BENCH_DEFAULT_URL,
        raw_text,
        payload,
        "Лист1:18",
    )

    assert key_public == key_editor


@pytest.mark.anyio
async def test_extract_registry_specialist_payload_falls_back_when_llm_is_down():
    class BrokenOllama:
        async def chat(self, *args, **kwargs):
            raise RuntimeError("ollama unavailable")

    pre = preprocess_for_llm(
        "Имя: Иван И.\nРоль: Java\nСтек: Java, Backend Developer\nГрейд: Senior\nСтавка: 3100",
        kind="BENCH",
    )

    specialist, warning = await _extract_registry_specialist_payload(BrokenOllama(), pre, pre.text)

    assert warning == "RuntimeError: ollama unavailable"
    assert specialist["role"] in {"Java", "Java-разработчик"}
    assert "Java" in specialist["stack"]


@pytest.mark.anyio
async def test_embed_registry_specialist_payload_accepts_async_embed_client():
    class AsyncEmbedOllama:
        async def embed(self, *args, **kwargs):
            return [0.1, 0.2, 0.3]

    embedding, warning = await _embed_registry_specialist_payload(
        AsyncEmbedOllama(),
        {"role": "QA", "stack": ["Manual"]},
    )

    assert embedding == [0.1, 0.2, 0.3]
    assert warning is None


def test_unavailable_own_bench_row_is_not_available_for_matching():
    raw_text = (
        "\u0418\u043c\u044f: \u0410\u043d\u0430\u0441\u0442\u0430\u0441\u0438\u044f \u041f.\n"
        "\u0420\u043e\u043b\u044c: QA Engineer\n"
        "\u0421\u0442\u0430\u0442\u0443\u0441: \u043d\u0430 \u043f\u0440\u043e\u0435\u043a\u0442\u0435"
    )

    assert not resolve_specialist_is_available({"is_available": True}, raw_text)


def test_partial_registry_fetch_guard_blocks_obvious_truncation(monkeypatch):
    monkeypatch.delenv("OWN_BENCH_SYNC_MIN_FETCH_RATIO", raising=False)

    assert _is_suspicious_partial_registry_fetch(1, 16)
    assert not _is_suspicious_partial_registry_fetch(15, 16)
    assert not _is_suspicious_partial_registry_fetch(1, 3)
>>>>>>> gitlab-backend/master
