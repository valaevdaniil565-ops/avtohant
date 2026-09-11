"""Эмбеддинги считались по одному на сообщение и вслепую перебирали два эндпоинта.

На проде full_refresh занимал 2-3.5 часа при 1300 сообщениях: при таймауте
одно сообщение стоило два полных таймаута по 120 секунд. Тесты закрепляют цену
вызова: сколько запросов уходит на сервер в каждом сценарии.
"""

import pytest
import requests

from app.llm.ollama_client import OllamaClient, OllamaHTTPError


@pytest.fixture
def client():
    return OllamaClient(host="http://ollama.test", embed_model="test-embed")


def _record_calls(client, responder):
    """Подменяем HTTP и считаем, какие пути и сколько раз были вызваны."""
    calls = []

    def fake_post(path, payload, *, timeout_s=None):
        calls.append(path)
        return responder(path, payload)

    client._post_json_sync = fake_post
    return calls


def test_working_endpoint_is_reused_instead_of_probing_both(client):
    """Первый вызов может искать путь, последующие — нет."""

    def responder(path, payload):
        if path == "/api/embeddings":
            raise OllamaHTTPError(path, 404, "not found")
        return {"embeddings": [[0.1, 0.2]]}

    calls = _record_calls(client, responder)

    assert client.embed("первый текст") == [0.1, 0.2]
    assert calls == ["/api/embeddings", "/api/embed"]

    calls.clear()
    assert client.embed("второй текст") == [0.1, 0.2]
    assert calls == ["/api/embed"], "мёртвый эндпоинт не должен опрашиваться снова"


def test_identical_text_is_not_sent_twice(client):
    calls = _record_calls(client, lambda path, payload: {"embedding": [0.5]})

    assert client.embed("одинаковый текст") == [0.5]
    assert client.embed("одинаковый текст") == [0.5]

    assert len(calls) == 1, "повтор того же текста должен браться из кэша"


def test_cached_vector_cannot_be_mutated_by_the_caller(client):
    _record_calls(client, lambda path, payload: {"embedding": [0.5]})

    first = client.embed("текст")
    first.append(999.0)

    assert client.embed("текст") == [0.5]


def test_timeout_does_not_burn_a_second_endpoint(client):
    """Ключевая правка: таймаут стоил 240 секунд на сообщение вместо 120."""

    def responder(path, payload):
        raise requests.exceptions.ReadTimeout("сервер молчит")

    calls = _record_calls(client, responder)

    assert client.embed("текст") == []
    assert calls == ["/api/embeddings"], "второй путь на том же хосте не поможет"


def test_embeddings_pause_after_repeated_failures(client):
    client.embed_failure_threshold = 3

    def responder(path, payload):
        raise requests.exceptions.ConnectionError("сервер недоступен")

    calls = _record_calls(client, responder)

    for index in range(10):
        assert client.embed(f"текст {index}") == []

    assert len(calls) == 3, f"после порога запросы должны прекратиться, а было {len(calls)}"


def test_pause_expires_and_the_server_gets_another_chance(client, monkeypatch):
    client.embed_failure_threshold = 1
    client.embed_cooldown_s = 60
    state = {"fail": True}

    def responder(path, payload):
        if state["fail"]:
            raise requests.exceptions.ConnectionError("сервер недоступен")
        return {"embedding": [0.7]}

    calls = _record_calls(client, responder)
    clock = {"now": 1000.0}
    monkeypatch.setattr("app.llm.ollama_client.time.monotonic", lambda: clock["now"])

    assert client.embed("а") == []
    assert client.embed("б") == [], "во время паузы запросов быть не должно"
    assert len(calls) == 1

    clock["now"] += 61
    state["fail"] = False
    assert client.embed("в") == [0.7], "после паузы сервер снова опрашивается"


def test_a_successful_call_resets_the_failure_counter(client):
    client.embed_failure_threshold = 2
    state = {"fail": True}

    def responder(path, payload):
        if state["fail"]:
            raise requests.exceptions.ConnectionError("сбой")
        return {"embedding": [0.3]}

    _record_calls(client, responder)

    assert client.embed("а") == []
    state["fail"] = False
    assert client.embed("б") == [0.3]
    state["fail"] = True
    assert client.embed("в") == []

    assert client._embed_paused_until == 0.0, "один сбой после успеха не должен включать паузу"


def test_server_error_is_not_treated_as_a_wrong_endpoint(client):
    """HTTP 500 значит «сервер сломан», перебирать пути бессмысленно."""

    def responder(path, payload):
        raise OllamaHTTPError(path, 500, "internal error")

    calls = _record_calls(client, responder)

    assert client.embed("текст") == []
    assert calls == ["/api/embeddings"]


def test_failed_call_is_not_cached_as_an_answer(client):
    state = {"fail": True}

    def responder(path, payload):
        if state["fail"]:
            raise requests.exceptions.ReadTimeout("таймаут")
        return {"embedding": [0.9]}

    _record_calls(client, responder)

    assert client.embed("текст") == []
    state["fail"] = False

    assert client.embed("текст") == [0.9], "пустой результат не должен застревать в кэше"


def test_embed_timeout_can_be_tuned_without_touching_code(monkeypatch):
    monkeypatch.setenv("EMBED_TIMEOUT_S", "25")

    assert OllamaClient(host="http://ollama.test").embed_timeout_s == 25


def test_embed_timeout_falls_back_to_the_common_timeout(monkeypatch):
    monkeypatch.delenv("EMBED_TIMEOUT_S", raising=False)

    assert OllamaClient(host="http://ollama.test", timeout_s=90).embed_timeout_s == 90


def test_missing_embed_model_costs_nothing(client):
    # В конструкторе пустая строка подменяется моделью по умолчанию,
    # поэтому «модель не настроена» воспроизводим прямым сбросом поля.
    client.embed_model = ""
    calls = _record_calls(client, lambda path, payload: {"embedding": [0.1]})

    assert client.embed("текст") == []
    assert calls == []
