import pytest

from app.services.own_specialists import (
    _build_registry_identity_key,
    _build_registry_source_meta,
    _embed_registry_specialist_payload,
    _extract_registry_specialist_name,
    _extract_registry_specialist_payload,
    _is_suspicious_partial_registry_fetch,
    _is_registry_specialist_candidate,
    _resolve_registry_specialist_name,
)
from app.services.availability import resolve_specialist_is_available
from app.pipeline import preprocess_for_llm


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
    assert meta["source_display"] == (
        "Менеджер: -; "
        "Ссылка на файл: https://disk.360.yandex.ru/i/Az1YZ4V0D1jx2g; "
        "Строка: 17; "
        "Специалист: Иван Иванов"
    )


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
    raw_text = (
        "Роль: Python Developer\n"
        "Стек: Python, FastAPI\n"
        "Ставка: 200000"
    )

    assert _resolve_registry_specialist_name(
        raw_text,
        {"name": "Иван Иванов", "role": "Python Developer"},
    ) == "-"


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
    assert specialist["role"] == "Java"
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
