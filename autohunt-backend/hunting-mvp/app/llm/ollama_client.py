<<<<<<< HEAD
import os
import json
import logging
=======
import hashlib
import os
import json
import logging
import time
>>>>>>> gitlab-backend/master
from typing import Any, Dict, Optional

import aiohttp
import requests

log = logging.getLogger(__name__)

<<<<<<< HEAD
=======
# Такой ответ значит «этого пути тут нет», а не «сервер не работает».
_ENDPOINT_MISSING_STATUSES = frozenset({404, 405, 501})
_EMBED_ENDPOINTS = ("/api/embeddings", "/api/embed")
_EMBED_CACHE_LIMIT = 8192


def _env_int(name: str, default: int) -> int:
    try:
        value = int(str(os.getenv(name, "")).strip())
    except (TypeError, ValueError):
        return default
    return value if value > 0 else default


class OllamaHTTPError(RuntimeError):
    """Ошибка Ollama с кодом ответа: по нему видно, стоит ли пробовать другой путь."""

    def __init__(self, path: str, status: int, body: str) -> None:
        super().__init__(f"{path} HTTP {status}: {body[:500]}")
        self.path = path
        self.status = status

>>>>>>> gitlab-backend/master

class OllamaClient:
    """
    Клиент для Ollama с авто-выбором endpoint.

    Поддерживаем env как у тебя:
      - OLLAMA_HOST (например http://localhost:11434)
      - LLM_MODEL   (например llama3:8b)

    Пытаемся по очереди:
      1) POST /api/chat
      2) POST /api/generate
      3) POST /v1/chat/completions (OpenAI-compatible)
    """

    def __init__(
        self,
        host: Optional[str] = None,
        model: Optional[str] = None,
        timeout_s: int = 120,
        base_url: Optional[str] = None,
        embed_model: Optional[str] = None,
    ) -> None:
        # backward-compatible: legacy code passes base_url/embed_model kwargs
        self.host = (host or base_url or os.getenv("OLLAMA_HOST") or "http://localhost:11434").rstrip("/")
        self.model = model or os.getenv("LLM_MODEL") or "llama3:8b"
        self.embed_model = embed_model or os.getenv("EMBED_MODEL") or "nomic-embed-text"
        self.timeout_s = timeout_s
<<<<<<< HEAD

    def _post_json_sync(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.host}{path}"
        r = requests.post(url, json=payload, timeout=self.timeout_s)
        body = r.text
        if r.status_code >= 400:
            raise RuntimeError(f"{path} HTTP {r.status_code}: {body[:500]}")
=======
        self.embed_timeout_s = _env_int("EMBED_TIMEOUT_S", timeout_s)
        # Если сервер эмбеддингов подряд не отвечает, дальше спрашивать бессмысленно:
        # на 1300 сообщениях это часы ожидания вместо секунд.
        self.embed_failure_threshold = _env_int("EMBED_FAILURE_THRESHOLD", 3)
        self.embed_cooldown_s = _env_int("EMBED_COOLDOWN_S", 300)
        self._embed_endpoint: str | None = None
        self._embed_cache: Dict[str, list[float]] = {}
        self._embed_failures = 0
        self._embed_paused_until = 0.0
        self._session: requests.Session | None = None

    def _requests_session(self) -> requests.Session:
        """Одна сессия на клиент: соединение переиспользуется вместо нового рукопожатия."""
        if self._session is None:
            self._session = requests.Session()
        return self._session

    def _post_json_sync(
        self,
        path: str,
        payload: Dict[str, Any],
        *,
        timeout_s: int | None = None,
    ) -> Dict[str, Any]:
        url = f"{self.host}{path}"
        r = self._requests_session().post(
            url, json=payload, timeout=timeout_s or self.timeout_s
        )
        body = r.text
        if r.status_code >= 400:
            raise OllamaHTTPError(path, r.status_code, body)
>>>>>>> gitlab-backend/master
        try:
            return json.loads(body)
        except Exception:
            return {"raw": body}

    async def _post_json(self, path: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        url = f"{self.host}{path}"
        timeout = aiohttp.ClientTimeout(total=self.timeout_s)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.post(url, json=payload) as r:
                text = await r.text()
                if r.status >= 400:
                    raise aiohttp.ClientResponseError(
                        request_info=r.request_info,
                        history=r.history,
                        status=r.status,
                        message=text[:500],
                        headers=r.headers,
                    )
                try:
                    return json.loads(text)
                except Exception:
                    return {"raw": text}

    async def preflight(self) -> Dict[str, Any]:
        """
        Пробуем определить, что вообще отвечает на host.
        В нормальной Ollama /api/tags существует (GET), но мы делаем POST как fallback.
        """
        results: Dict[str, Any] = {"host": self.host, "model": self.model, "checks": {}}

        # try POST /api/tags (некоторые прокси могут не поддержать GET)
        try:
            data = await self._post_json("/api/tags", {})
            results["checks"]["/api/tags(POST)"] = "OK"
            # не логируем полный json, он может быть большой
        except Exception as e:
            results["checks"]["/api/tags(POST)"] = f"FAIL: {type(e).__name__}"

        # try /api/chat (пустой запрос — ожидаемо может упасть по модели, но важно 404/не 404)
        try:
            _ = await self._post_json(
                "/api/chat",
                {
                    "model": self.model,
                    "messages": [{"role": "user", "content": "ping"}],
                    "stream": False,
                },
            )
            results["checks"]["/api/chat"] = "OK"
        except aiohttp.ClientResponseError as e:
            results["checks"]["/api/chat"] = f"HTTP {e.status}"
        except Exception as e:
            results["checks"]["/api/chat"] = f"FAIL: {type(e).__name__}"

        # try /api/generate
        try:
            _ = await self._post_json(
                "/api/generate",
                {"model": self.model, "prompt": "ping", "stream": False},
            )
            results["checks"]["/api/generate"] = "OK"
        except aiohttp.ClientResponseError as e:
            results["checks"]["/api/generate"] = f"HTTP {e.status}"
        except Exception as e:
            results["checks"]["/api/generate"] = f"FAIL: {type(e).__name__}"

        # try /v1/chat/completions
        try:
            _ = await self._post_json(
                "/v1/chat/completions",
                {
                    "model": self.model,
                    "messages": [{"role": "user", "content": "ping"}],
                    "temperature": 0.0,
                    "max_tokens": 8,
                },
            )
            results["checks"]["/v1/chat/completions"] = "OK"
        except aiohttp.ClientResponseError as e:
            results["checks"]["/v1/chat/completions"] = f"HTTP {e.status}"
        except Exception as e:
            results["checks"]["/v1/chat/completions"] = f"FAIL: {type(e).__name__}"

        return results

    async def chat(
        self,
        system_prompt: str,
        user_text: str,
        temperature: float = 0.0,
        num_predict: int = 1024,
        json_mode: bool = False,
    ) -> str:
        # 1) /api/chat
        try:
            payload = {
                "model": self.model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_text},
                ],
                "stream": False,
                "options": {"temperature": temperature, "num_predict": num_predict},
            }
            if json_mode:
                payload["format"] = "json"

            data = await self._post_json("/api/chat", payload)
            msg = data.get("message") or {}
            if isinstance(msg.get("content"), str):
                return msg["content"].strip()
            if isinstance(data.get("response"), str):
                return data["response"].strip()
            return json.dumps(data, ensure_ascii=False).strip()

        except aiohttp.ClientResponseError as e:
            if e.status != 404:
                raise
            log.warning("/api/chat not found (404) on %s, trying /api/generate", self.host)

        # 2) /api/generate
        try:
            prompt = f"{system_prompt}\n\nUSER_MESSAGE:\n{user_text}"
            payload = {
                "model": self.model,
                "prompt": prompt,
                "stream": False,
                "options": {"temperature": temperature, "num_predict": num_predict},
            }
            if json_mode:
                payload["format"] = "json"

            data = await self._post_json("/api/generate", payload)
            if isinstance(data.get("response"), str):
                return data["response"].strip()
            if isinstance(data.get("raw"), str):
                return data["raw"].strip()
            return json.dumps(data, ensure_ascii=False).strip()

        except aiohttp.ClientResponseError as e:
            if e.status != 404:
                raise
            log.warning("/api/generate not found (404) on %s, trying /v1/chat/completions", self.host)

        # 3) OpenAI-compatible /v1/chat/completions
        data = await self._post_json(
            "/v1/chat/completions",
            {
                "model": self.model,
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_text},
                ],
                "temperature": temperature,
                "max_tokens": num_predict,
            },
        )
        try:
            return data["choices"][0]["message"]["content"].strip()
        except Exception:
            return json.dumps(data, ensure_ascii=False).strip()

    def generate(
        self,
        system: str,
        prompt: str,
        temperature: float = 0.0,
        max_tokens: int = 1024,
    ) -> str:
        """
        Legacy sync API used by scripts/handlers.
        """
        # 1) /api/chat
        try:
            data = self._post_json_sync(
                "/api/chat",
                {
                    "model": self.model,
                    "messages": [
                        {"role": "system", "content": system or ""},
                        {"role": "user", "content": prompt or ""},
                    ],
                    "stream": False,
                    "options": {"temperature": float(temperature), "num_predict": int(max_tokens)},
                },
            )
            msg = data.get("message") or {}
            if isinstance(msg.get("content"), str):
                return msg["content"].strip()
            if isinstance(data.get("response"), str):
                return data["response"].strip()
            return json.dumps(data, ensure_ascii=False).strip()
        except Exception:
            pass

        # 2) /api/generate
        prompt_full = f"{system or ''}\n\nUSER_MESSAGE:\n{prompt or ''}"
        data = self._post_json_sync(
            "/api/generate",
            {
                "model": self.model,
                "prompt": prompt_full,
                "stream": False,
                "options": {"temperature": float(temperature), "num_predict": int(max_tokens)},
            },
        )
        if isinstance(data.get("response"), str):
            return data["response"].strip()
        if isinstance(data.get("raw"), str):
            return data["raw"].strip()
        return json.dumps(data, ensure_ascii=False).strip()

<<<<<<< HEAD
    def embed(self, text_in: str) -> list[float]:
        """
        Legacy sync embeddings API used by scripts/handlers.
        Returns [] when embedding endpoint is unavailable.
=======
    def _embed_cache_key(self, text_value: str) -> str:
        digest = hashlib.sha256(text_value.encode("utf-8", "replace")).hexdigest()
        return f"{self.embed_model}:{digest}"

    def _remember_embedding(self, key: str, vector: list[float]) -> None:
        if len(self._embed_cache) >= _EMBED_CACHE_LIMIT:
            self._embed_cache.clear()
        self._embed_cache[key] = list(vector)

    def _embed_endpoint_order(self) -> tuple[str, ...]:
        """Рабочий путь запоминаем: перебирать оба на каждом сообщении незачем."""
        if self._embed_endpoint is None:
            return _EMBED_ENDPOINTS
        others = tuple(path for path in _EMBED_ENDPOINTS if path != self._embed_endpoint)
        return (self._embed_endpoint, *others)

    def _embed_payload(self, path: str, text_value: str) -> Dict[str, Any]:
        if path == "/api/embed":
            return {"model": self.embed_model, "input": text_value}
        return {"model": self.embed_model, "prompt": text_value}

    @staticmethod
    def _parse_embedding(path: str, data: Dict[str, Any]) -> list[float]:
        vector = data.get("embedding")
        if isinstance(vector, list) and vector:
            return vector
        vectors = data.get("embeddings")
        if isinstance(vectors, list) and vectors and isinstance(vectors[0], list):
            return vectors[0]
        return []

    def _embeddings_paused(self) -> bool:
        if not self._embed_paused_until:
            return False
        if time.monotonic() < self._embed_paused_until:
            return True
        # Пауза вышла: даём серверу ещё один шанс, вдруг это была разовая просадка.
        self._embed_paused_until = 0.0
        self._embed_failures = 0
        return False

    def _note_embed_failure(self) -> None:
        self._embed_failures += 1
        if self._embed_failures < self.embed_failure_threshold:
            return
        self._embed_paused_until = time.monotonic() + self.embed_cooldown_s
        log.warning(
            "Embeddings disabled for %ss after %s consecutive failures on %s. "
            "Records will be saved without embeddings.",
            self.embed_cooldown_s,
            self._embed_failures,
            self.host,
        )

    def embed(self, text_in: str) -> list[float]:
        """Считаем эмбеддинг, экономя на повторах и на неотвечающем сервере.

        Раньше каждый вызов вслепую пробовал оба эндпоинта, поэтому при таймауте
        одно сообщение стоило два полных таймаута, а тысяча сообщений — часы.
>>>>>>> gitlab-backend/master
        """
        if not self.embed_model:
            return []

<<<<<<< HEAD
        # 1) /api/embeddings
        try:
            data = self._post_json_sync(
                "/api/embeddings",
                {"model": self.embed_model, "prompt": text_in},
            )
            emb = data.get("embedding")
            if isinstance(emb, list):
                return emb
        except Exception:
            pass

        # 2) /api/embed
        try:
            data = self._post_json_sync(
                "/api/embed",
                {"model": self.embed_model, "input": text_in},
            )
            embs = data.get("embeddings")
            if isinstance(embs, list) and embs and isinstance(embs[0], list):
                return embs[0]
        except Exception:
            pass
=======
        text_value = text_in or ""
        cache_key = self._embed_cache_key(text_value)
        cached = self._embed_cache.get(cache_key)
        if cached is not None:
            return list(cached)
        if self._embeddings_paused():
            return []

        for path in self._embed_endpoint_order():
            try:
                data = self._post_json_sync(
                    path,
                    self._embed_payload(path, text_value),
                    timeout_s=self.embed_timeout_s,
                )
            except OllamaHTTPError as exc:
                if exc.status in _ENDPOINT_MISSING_STATUSES:
                    continue
                self._note_embed_failure()
                return []
            except Exception:
                # Сервер не ответил. Другой путь на том же хосте не поможет,
                # а второй таймаут удвоит цену сообщения.
                self._note_embed_failure()
                return []

            vector = self._parse_embedding(path, data)
            if vector:
                self._embed_endpoint = path
                self._embed_failures = 0
                self._remember_embedding(cache_key, vector)
                return list(vector)
>>>>>>> gitlab-backend/master

        return []


ollama = OllamaClient()
