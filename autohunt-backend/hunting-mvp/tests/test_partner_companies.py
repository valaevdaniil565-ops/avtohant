<<<<<<< HEAD
from app.services.partner_companies import detect_partner_company_mention, extract_partner_company_counts_from_sheet
=======
from app.services.partner_companies import (
    detect_partner_company_mention,
    extract_partner_company_counts_from_sheet,
    is_known_bench_partner_name,
    resolve_known_bench_partner_name_by_url,
)
from app.services.partner_registry_defaults import DEFAULT_PARTNER_BENCH_SOURCE_URLS
>>>>>>> gitlab-backend/master


class _FakeItem:
    def __init__(self, text: str):
        self.text = text


class _FakeRes:
    def __init__(self, items):
        self.ok = True
        self.items = items


class _FakeClient:
    def __init__(self, res):
        self._res = res

    def fetch_url(self, url: str):
        return self._res


def test_detect_partner_company_mention():
    text_in = "Ищем Java разработчика в команду СберБизнес."
    hit = detect_partner_company_mention(text_in, ["Сбер", "Лемана Про"])
    assert hit == "Сбер"


def test_extract_partner_company_counts_from_sheet_uses_aliases():
    items = [
        _FakeItem("Описание проекта: СберБизнес, команда core"),
        _FakeItem("Заказчик: Sber CIB"),
        _FakeItem("Клиент: Лемана Про"),
    ]
    fake = _FakeClient(_FakeRes(items))
    counts = extract_partner_company_counts_from_sheet("https://example.com/sheet", fake)
    assert counts.get("Сбер") == 2
    assert counts.get("Лемана Про") == 1
<<<<<<< HEAD
=======


def test_known_bench_partners_include_current_registry_names():
    for name in ("It Implant", "Джетлин", "DoubleUp", "Артокон", "YLab", "SHEVEREV", "Promo IT", "Afterlogic", "ZenCode"):
        assert is_known_bench_partner_name(name)


def test_resolve_current_registry_sheet_ids_to_partner_names():
    assert resolve_known_bench_partner_name_by_url(
        "https://docs.google.com/spreadsheets/d/1T1GL7_NCfFUi267xNIWERe4HtX3QV48yzjDOMY7HkMg/edit?gid=0#gid=0"
    ) == "It Implant"
    assert resolve_known_bench_partner_name_by_url(
        "https://docs.google.com/spreadsheets/d/1g1iPBcRoIrP4M0Jx-CIjaiYWXnFWFxVrIH9zvmcMLUw/edit?gid=0#gid=0"
    ) == "DoubleUp"
    assert resolve_known_bench_partner_name_by_url(
        "https://docs.google.com/spreadsheets/d/14O1PHtEg-gFM63rSqJFxXEk9O8pkdNFT3kc-1AIOCNw/edit?gid=0#gid=0"
    ) == "SHEVEREV"
    assert resolve_known_bench_partner_name_by_url("https://t.me/jetlynFreedevelopers") == "Джетлин"
    assert resolve_known_bench_partner_name_by_url("https://telegram.me/jetlynFreedevelopers") == "Джетлин"


def test_current_registry_sheet_ids_are_in_default_bench_sources():
    defaults_blob = "\n".join(DEFAULT_PARTNER_BENCH_SOURCE_URLS)
    assert "1T1GL7_NCfFUi267xNIWERe4HtX3QV48yzjDOMY7HkMg" in defaults_blob
    assert "1g1iPBcRoIrP4M0Jx-CIjaiYWXnFWFxVrIH9zvmcMLUw" in defaults_blob
    assert "14O1PHtEg-gFM63rSqJFxXEk9O8pkdNFT3kc-1AIOCNw" in defaults_blob
    assert "1Eks3BDuTBYV9CMIqoUdnPLpXUb5o9cZQWGBUOiAUkbQ" in defaults_blob
    assert "1XV0RFk75AmLYsW8JJvrzlp2l93BwZ8aJyenq42D51DI" in defaults_blob
    assert "17XtxyUIXA78e7eycqw9cPyMJl5eSpgDfTACDWi6oolg" in defaults_blob
>>>>>>> gitlab-backend/master
