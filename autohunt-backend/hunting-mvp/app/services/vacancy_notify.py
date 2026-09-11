"""Notify managers about newly created vacancies via Telegram bot.

Destination is configured later through VACANCY_NOTIFY_CHAT_IDS (comma-separated).
When the list is empty, delivery is a no-op so the feature can ship before chat ids are known.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Callable

import requests

from app.bots.views import b, h, join_nonempty, link
from app.services.app_settings import get_setting
from app.services.telegram_http import get_telegram_request_proxies, telegram_api_url

log = logging.getLogger(__name__)

VACANCY_NOTIFY_CHAT_IDS_KEY = "vacancy_notify_chat_ids"
VACANCY_NOTIFY_CHAT_IDS_ENV = "VACANCY_NOTIFY_CHAT_IDS"
# Backward-compatible alias from the earlier collector-notify discussion.
VACANCY_NOTIFY_CHAT_IDS_ALIASES = ("COLLECTOR_NOTIFY_CHAT_IDS",)


def parse_notify_chat_ids(raw: str | None = None) -> list[int]:
    if raw is None:
        raw = os.getenv(VACANCY_NOTIFY_CHAT_IDS_ENV, "").strip()
        if not raw:
            for alias in VACANCY_NOTIFY_CHAT_IDS_ALIASES:
                raw = os.getenv(alias, "").strip()
                if raw:
                    break
    chat_ids: list[int] = []
    seen: set[int] = set()
    for part in str(raw or "").split(","):
        token = part.strip()
        if not token:
            continue
        try:
            chat_id = int(token)
        except ValueError:
            log.warning("Skipping invalid vacancy notify chat id: %s", token)
            continue
        if chat_id in seen:
            continue
        seen.add(chat_id)
        chat_ids.append(chat_id)
    return chat_ids


def resolve_vacancy_notify_chat_ids(engine=None) -> list[int]:
    """Prefer DB setting, then env vars."""
    if engine is not None:
        stored = get_setting(engine, VACANCY_NOTIFY_CHAT_IDS_KEY)
        if str(stored or "").strip():
            return parse_notify_chat_ids(str(stored))
    return parse_notify_chat_ids()


def vacancy_notify_enabled(*, chat_ids: list[int] | None = None, bot_token: str | None = None) -> bool:
    token = (bot_token if bot_token is not None else os.getenv("BOT_TOKEN", "")).strip()
    ids = chat_ids if chat_ids is not None else parse_notify_chat_ids()
    flag = os.getenv("VACANCY_NOTIFY_ENABLED", "true").strip().lower()
    if flag in {"0", "false", "no", "off"}:
        return False
    return bool(token and ids)


def _format_rate(item: dict[str, Any]) -> str | None:
    rate_min = item.get("rate_min")
    rate_max = item.get("rate_max")
    currency = str(item.get("currency") or "RUB").strip() or "RUB"
    if rate_min is None and rate_max is None:
        return None
    if rate_min is not None and rate_max is not None and int(rate_min) != int(rate_max):
        return f"{int(rate_min)}–{int(rate_max)} {currency}"
    value = rate_max if rate_max is not None else rate_min
    return f"{int(value)} {currency}"


def _format_stack(item: dict[str, Any]) -> str | None:
    stack = item.get("stack") or []
    if isinstance(stack, str):
        value = stack.strip()
        return value or None
    if isinstance(stack, list):
        parts = [str(part).strip() for part in stack if str(part or "").strip()]
        return ", ".join(parts[:8]) if parts else None
    return None


def render_new_vacancy_notification(item: dict[str, Any]) -> str:
    role = str(item.get("role") or "Вакансия").strip() or "Вакансия"
    grade = str(item.get("grade") or "").strip()
    company = str(item.get("company") or "").strip()
    location = str(item.get("location") or "").strip()
    source = str(item.get("source_name") or item.get("chat_title") or "").strip()
    message_url = str(item.get("message_url") or item.get("source_url") or "").strip()
    rate = _format_rate(item)
    stack = _format_stack(item)

    lines = [b("Новая вакансия"), f"Роль: {h(role)}"]
    if grade:
        lines.append(f"Грейд: {h(grade)}")
    if rate:
        lines.append(f"Ставка: {h(rate)}")
    if stack:
        lines.append(f"Стек: {h(stack)}")
    if company:
        lines.append(f"Компания: {h(company)}")
    if location:
        lines.append(f"Локация: {h(location)}")
    if source:
        lines.append(f"Источник: {h(source)}")
    if message_url:
        lines.append(f"Ссылка: {link('открыть пост', message_url)}")
    return join_nonempty(lines)


def _send_html(token: str, chat_id: int, html_text: str) -> None:
    response = requests.post(
        telegram_api_url(token, "sendMessage"),
        json={
            "chat_id": chat_id,
            "text": html_text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
        proxies=get_telegram_request_proxies(),
        timeout=30,
    )
    if response.status_code >= 400:
        raise RuntimeError(f"Telegram send failed HTTP {response.status_code}: {response.text[:300]}")


def notify_new_vacancies(
    items: list[dict[str, Any]],
    *,
    send_html: Callable[[str, int, str], None] | None = None,
    bot_token: str | None = None,
    chat_ids: list[int] | None = None,
) -> dict[str, int]:
    """Send one Telegram message per newly created vacancy.

    Returns delivery counters. Never raises for empty configuration.
    """
    payloads = [item for item in items if isinstance(item, dict)]
    if not payloads:
        return {"candidates": 0, "delivered": 0, "failed": 0, "skipped": 0}

    token = (bot_token if bot_token is not None else os.getenv("BOT_TOKEN", "")).strip()
    ids = chat_ids if chat_ids is not None else parse_notify_chat_ids()
    if not vacancy_notify_enabled(chat_ids=ids, bot_token=token):
        return {"candidates": len(payloads), "delivered": 0, "failed": 0, "skipped": len(payloads)}

    sender = send_html or _send_html
    delivered = 0
    failed = 0
    for item in payloads:
        html_text = render_new_vacancy_notification(item)
        for chat_id in ids:
            try:
                sender(token, chat_id, html_text)
                delivered += 1
            except Exception:
                failed += 1
                log.exception(
                    "Failed to deliver new vacancy notification chat_id=%s vacancy_id=%s",
                    chat_id,
                    item.get("entity_id") or item.get("id"),
                )
    return {
        "candidates": len(payloads),
        "delivered": delivered,
        "failed": failed,
        "skipped": 0,
    }


def render_morning_health_notification(*, refresh_ok: bool, refresh_status: str | None = None) -> str:
    if refresh_ok:
        return join_nonempty(
            [
                b("Сервис работает"),
                "Обновление в 08:00 прошло успешно.",
                "Matcher доступен, утренний full refresh завершён.",
            ]
        )
    status = h(str(refresh_status or "unknown"))
    return join_nonempty(
        [
            b("Сервис работает, но обновление 08:00 не подтверждено"),
            f"Статус утреннего full refresh: {status}.",
            "Проверьте очередь jobs / логи worker.",
        ]
    )


def notify_morning_health(
    *,
    refresh_ok: bool,
    refresh_status: str | None = None,
    send_html: Callable[[str, int, str], None] | None = None,
    bot_token: str | None = None,
    chat_ids: list[int] | None = None,
) -> dict[str, int]:
    token = (bot_token if bot_token is not None else os.getenv("BOT_TOKEN", "")).strip()
    ids = chat_ids if chat_ids is not None else parse_notify_chat_ids()
    flag = os.getenv("MORNING_HEALTH_NOTIFY_ENABLED", "true").strip().lower()
    if flag in {"0", "false", "no", "off"}:
        return {"delivered": 0, "failed": 0, "skipped": 1}
    if not vacancy_notify_enabled(chat_ids=ids, bot_token=token):
        return {"delivered": 0, "failed": 0, "skipped": 1}

    html_text = render_morning_health_notification(refresh_ok=refresh_ok, refresh_status=refresh_status)
    sender = send_html or _send_html
    delivered = 0
    failed = 0
    for chat_id in ids:
        try:
            sender(token, chat_id, html_text)
            delivered += 1
        except Exception:
            failed += 1
            log.exception("Failed to deliver morning health notification chat_id=%s", chat_id)
    return {"delivered": delivered, "failed": failed, "skipped": 0}
