from __future__ import annotations

import re
from collections import Counter
from typing import Iterable

from sqlalchemy import text

from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
<<<<<<< HEAD
=======
from app.services.registry_source_import import REGISTRY_BENCH_COLUMN, extract_registry_source_candidates
from app.integrations.mcp_source_fetcher.url_router import classify_url
>>>>>>> gitlab-backend/master


_COMPANY_FIELD_RE = re.compile(
    r"(?im)(?:компан(?:ия|ии)|заказчик|клиент|customer|client)\s*[:\-]\s*([^\n|,;]{2,120})"
)
_REGISTRY_PARTNER_LINE_RE = re.compile(r"(?m)^([^:\n]{2,80})\s*:\s*([^\n]{2,200})$")
_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)

_ALIAS_PATTERNS: dict[str, tuple[re.Pattern[str], ...]] = {
    "Сбер": (
        re.compile(r"(?i)\bсбер\w*\b"),
        re.compile(r"(?i)\bsber(?:bank|business|cib|\w*)?\b"),
    ),
    "Лемана Про": (
        re.compile(r"(?i)\bлемана\s*про\b"),
        re.compile(r"(?i)\blemana\b"),
    ),
}

_REGISTRY_SKIP_KEYS = {
    "entity type hint",
<<<<<<< HEAD
=======
    "активные",
    "активный",
    "active",
>>>>>>> gitlab-backend/master
    "роль",
    "стек",
    "резюме",
    "канала нет",
    "усн",
    "россия, снг",
    "350+",
    "аутсорсинг, аутстаффинг, продуктовая разработка",
    "работаем по процессам аутстаффа преимущественно. стеков много, основного нет",
    "java, kotlin, net, python, go, node.js, php",
    "react, angular, vue, typescript, javascript, html / css",
    "ios (swift / objective-c), android (kotlin / java), flutter, react native",
    "postgresql, mysql / mariadb, oracle, ms sql, mongodb, redis, clickhouse",
    "docker, kubernetes, helm, gitlab ci / github actions / jenkins, aws, gcp, azure, on-prem",
    "банки, финтех, ритейл, промышленность",
    "bi, ml",
    "да",
}
<<<<<<< HEAD
_INVALID_COMPANY_VALUES = {
=======

BENCH_PARTNER_CANONICAL_NAMES = {
    "тимфорс": "Тимфорс",
    "teamforce": "Тимфорс",
    "a2seven": "A2SEVEN",
    "itfb": "ITFB",
    "dex": "Dex",
    "dexagregator": "Dex",
    "globus": "Globus",
    "it implant": "It Implant",
    "itimplant": "It Implant",
    "фортех": "Фортех",
    "fortech": "Фортех",
    "zebrains": "ZeBrains",
    "kvando": "KVANDO",
    "brief": "Brief",
    "itwit": "ITWit",
    "owlsgroup": "Owlsgroup",
    "softwarecats": "SoftwareCats",
    "запускай": "Запускай",
    "zapuskai": "Запускай",
    "bls soft": "BLS soft",
    "blssoft": "BLS soft",
    "i staff it": "I staff IT",
    "istaff it": "I staff IT",
    "aspirity": "Аспирити",
    "аспирити": "Аспирити",
    "mia dev": "Mia Dev",
    "miadev": "Mia Dev",
    "джетлин": "Джетлин",
    "jetlyn": "Джетлин",
    "jetlynfreedevelopers": "Джетлин",
    "этискон": "Этискон",
    "etiscon": "Этискон",
    "адваланж": "Адваланж",
    "advalange": "Адваланж",
    "doubleup": "DoubleUp",
    "артокон": "Артокон",
    "artokon": "Артокон",
    "ylab": "YLab",
    "sheverev": "SHEVEREV",
    "promo it": "Promo IT",
    "promoit": "Promo IT",
    "afterlogic": "Afterlogic",
    "zencode": "ZenCode",
}
BENCH_PARTNER_CANONICAL_NAME_SET = frozenset(BENCH_PARTNER_CANONICAL_NAMES.values())
BENCH_PARTNER_NAME_BY_GOOGLE_SHEET_ID = {
    "13lNYh9lTQpdXZmP9P7Ld5gZB2lhz4z2R": "Тимфорс",
    "14IO-f8ajsLlJBUT3gGXJMK-RccFtesWUc2TfwZo-Ht4": "ITWit",
    "14O1PHtEg-gFM63rSqJFxXEk9O8pkdNFT3kc-1AIOCNw": "SHEVEREV",
    "17WiFYCShDjXkGQWUDkNiDekTILMwR0S4NsSR48VvI3c": "KVANDO",
    "17XtxyUI7PWguZUiC0fepLwEPj87TMNuIrFUY-bXMF9g": "A2SEVEN",
    "17XtxyUIXA78e7eycqw9cPyMJl5eSpgDfTACDWi6oolg": "A2SEVEN",
    "18kxfas69gOHwNy_AYUZQ88b_LpDJLQD8-o5LAOny0V4": "ITFB",
    "1T1GL7_NCfFUi267xNIWERe4HtX3QV48yzjDOMY7HkMg": "It Implant",
    "1DEg0Ad21KKS6MM5XO447K7Ki3x48-cZf6-36M6GJWJs": "I staff IT",
    "1Eks3BDuTBYV9CMIqoUdnPLpXUb5o9cZQWGBUOiAUkbQ": "Brief",
    "1HVOshyYl3oum5QCUSIFHy6vdgFFH5M3BTWE3Bdx_zEw": "BLS soft",
    "1SlYscDZm6peAOikVF-6ITOQrIytu4GDLZUoJlz7bl_c": "Globus",
    "1VAfDRA2cBDDUXjihR5APn5v6uECi2NPp": "Адваланж",
    "1XV6ThZLSO72RyOCRoJgQBfFvDxUoHEC38bASyJh0AEM": "Запускай",
    "1XV0RFk75AmLYsW8JJvrzlp2l93BwZ8aJyenq42D51DI": "Запускай",
    "1a91bsEF-QphXdV_UkiIGVUsXad_-yIMpK0yx4UeW-So": "Dex",
    "1a_niSOrZIbNTeDsbuzka0dGSqaG9z26Vf_fBiNWZgig": "Аспирити",
    "1g1iPBcRoIrP4M0Jx-CIjaiYWXnFWFxVrIH9zvmcMLUw": "DoubleUp",
    "1i3E5mg4BGGYA8uarJcdOYaQfwbXsNFOmjc4dCz3DdRQ": "Фортех",
    "1iMGn6PwUzwROB3ZDydYdimA_t-Y6uZEC7zvZM9p1MqY": "Этискон",
    "1l8S56tKiF7uhdj09c1rTnufrJMDFoSVU8LrqoueITpE": "ZeBrains",
    "1qeXP_TG3AXRSvtgqVikzJvSHZkt-ZAzZSevYIKgqL44": "SoftwareCats",
    "1upP-l79HZWIt8HjRPQJLyMxYQFhZxtgth14IEuxrpQs": "Mia Dev",
    "1uvcnlqVZzjYZpioECxasWgyp1QzslKEi": "Owlsgroup",
}
BENCH_PARTNER_NAME_BY_SOURCE_URL_KEY = {
    "t.me/jetlynfreedevelopers": "Джетлин",
    "telegram.me/jetlynfreedevelopers": "Джетлин",
}
_REGISTRY_PARTNER_NAME_KEYS = {
    "активные",
    "активный",
    "active",
    "партнер",
    "партнёр",
    "partner",
    "компания",
    "company",
    "название партнера",
    "название партнёра",
}
_INVALID_COMPANY_VALUES = {
    "активные",
    "активный",
    "active",
    "партнер",
    "партнёр",
    "partner",
    "компания",
    "company",
    "название",
    "источник",
>>>>>>> gitlab-backend/master
    "банки",
    "финтех",
    "ритейл",
    "промышленность",
    "гос",
    "россия",
    "снг",
    "европа",
    "нет",
    "нету",
}


def ensure_partner_companies_table(engine) -> None:
    q = text(
        """
        CREATE TABLE IF NOT EXISTS partner_companies (
          id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
          canonical_name VARCHAR(255) NOT NULL UNIQUE,
          mentions_count INTEGER NOT NULL DEFAULT 0,
          source_url VARCHAR(1024),
          created_at TIMESTAMPTZ DEFAULT NOW(),
          updated_at TIMESTAMPTZ DEFAULT NOW()
        )
        """
    )
    with engine.begin() as c:
        c.execute(q)


def load_partner_company_names(engine) -> list[str]:
<<<<<<< HEAD
    with engine.begin() as c:
        rows = c.execute(
            text(
                """
                SELECT canonical_name
                FROM partner_companies
                WHERE mentions_count > 0
                ORDER BY mentions_count DESC, canonical_name ASC
                """
            )
        ).scalars().all()
=======
    try:
        with engine.begin() as c:
            rows = c.execute(
                text(
                    """
                    SELECT canonical_name
                    FROM partner_companies
                    WHERE mentions_count > 0
                    ORDER BY mentions_count DESC, canonical_name ASC
                    """
                )
            ).scalars().all()
    except Exception:
        # This cache is only a hint for partner-name detection. If old local DB
        # rows contain broken encoding, imports must continue without it.
        return []
>>>>>>> gitlab-backend/master
    return [str(x).strip() for x in rows if str(x).strip()]


def upsert_partner_company_mentions(
    engine,
    counts: dict[str, int],
    *,
    source_url: str | None = None,
) -> None:
    if not counts:
        return
    q = text(
        """
        INSERT INTO partner_companies(canonical_name, mentions_count, source_url, updated_at)
        VALUES (:name, :cnt, :src, NOW())
        ON CONFLICT(canonical_name) DO UPDATE
          SET mentions_count = partner_companies.mentions_count + EXCLUDED.mentions_count,
              source_url = COALESCE(EXCLUDED.source_url, partner_companies.source_url),
              updated_at = NOW()
        """
    )
    with engine.begin() as c:
        for name, cnt in counts.items():
<<<<<<< HEAD
            if not name or cnt <= 0:
                continue
            c.execute(q, {"name": name, "cnt": int(cnt), "src": source_url})
=======
            safe_name = _db_safe_text(str(name or ""), max_len=255)
            if not safe_name or cnt <= 0:
                continue
            c.execute(q, {"name": safe_name, "cnt": int(cnt), "src": _db_safe_text(source_url, max_len=1024)})
>>>>>>> gitlab-backend/master


def detect_partner_company_mention(text_in: str, partner_names: Iterable[str]) -> str | None:
    t = (text_in or "").lower()
    if not t:
        return None
    for raw_name in partner_names:
        name = (raw_name or "").strip()
        if not name:
            continue
        alias = _normalize_company_name(name).lower()
        if alias and alias in t:
            return name
    return None


def extract_partner_company_counts_from_sheet(
    sheet_url: str,
    client: MCPSourceFetcherClient,
) -> dict[str, int]:
    res = client.fetch_url(sheet_url)
    if not res.ok:
        return {}
    counter: Counter[str] = Counter()
    for item in res.items:
        companies = _extract_company_candidates(item.text)
        for c in companies:
            counter[c] += 1
    return dict(counter)


def extract_partner_company_sources_from_sheet(
    sheet_url: str,
    client: MCPSourceFetcherClient,
) -> list[dict[str, str]]:
    res = client.fetch_url(sheet_url)
    if not res.ok:
        return []

<<<<<<< HEAD
    entries: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for item in res.items:
        partner_name = _extract_registry_partner_name(item.text)
        if not partner_name:
            continue
        partner_url = _extract_registry_partner_source_url(item.text)
        if not partner_url:
            continue
        key = (partner_name, partner_url)
        if key in seen:
            continue
        seen.add(key)
        entries.append(
            {
                "name": partner_name,
                "source_url": partner_url,
                "registry_url": sheet_url,
            }
        )
    return entries
=======
    entries_by_name: dict[str, dict[str, str]] = {}
    for candidate in extract_registry_source_candidates(res.items, target_columns=(REGISTRY_BENCH_COLUMN,)):
        partner_name = _normalize_company_name(candidate.company_name)
        partner_url = str(candidate.source_url or "").strip()
        if (
            not partner_name
            or not is_known_bench_partner_name(partner_name)
            or not partner_url
            or not _is_supported_partner_source_url(partner_url)
        ):
            continue
        existing = entries_by_name.get(partner_name)
        if existing and existing.get("source_url"):
            continue
        entries_by_name[partner_name] = {
            "name": partner_name,
            "source_url": partner_url,
            "registry_url": sheet_url,
        }
    if entries_by_name:
        return list(entries_by_name.values())

    for item in res.items:
        partner_name = _extract_registry_partner_name(item.text)
        if not partner_name or not is_known_bench_partner_name(partner_name):
            continue
        partner_url = _extract_registry_partner_source_url(item.text)
        if partner_url and not _is_supported_partner_source_url(partner_url):
            partner_url = ""
        existing = entries_by_name.get(partner_name)
        if existing and (existing.get("source_url") or not partner_url):
            continue
        entries_by_name[partner_name] = {
            "name": partner_name,
            "source_url": partner_url or "",
            "registry_url": sheet_url,
        }
    return list(entries_by_name.values())
>>>>>>> gitlab-backend/master


def _extract_company_candidates(text_in: str) -> set[str]:
    out: set[str] = set()
    t = text_in or ""
    if not t:
        return out

    # Known aliases (one hit per row).
    for canonical, pats in _ALIAS_PATTERNS.items():
        if any(p.search(t) for p in pats):
            out.add(canonical)

    # Explicit company fields, if present.
    for m in _COMPANY_FIELD_RE.finditer(t):
        v = _normalize_company_name(m.group(1))
        if v:
            out.add(v)
    registry_name = _extract_registry_partner_name(t)
    if registry_name:
        out.add(registry_name)
    return out


def _extract_registry_partner_name(text_in: str) -> str:
<<<<<<< HEAD
=======
    lines = [line.strip() for line in str(text_in or "").splitlines() if line.strip()]

    # The current partner registry keeps the display name in the left column
    # titled "Активные"; depending on the sheet exporter it can arrive either
    # as "Активные: Partner" or as two adjacent lines.
    for idx, line in enumerate(lines):
        if ":" in line:
            left, right = line.split(":", 1)
            if left.strip().lower() in _REGISTRY_PARTNER_NAME_KEYS:
                value = _normalize_company_name(right)
                if value:
                    return value
            continue

        low = line.lower().strip(" .,:;|")
        if low in _REGISTRY_PARTNER_NAME_KEYS and idx + 1 < len(lines):
            value = _normalize_company_name(lines[idx + 1])
            if value:
                return value
        for key in _REGISTRY_PARTNER_NAME_KEYS:
            if low.startswith(f"{key} "):
                value = _normalize_company_name(line[len(key):])
                if value:
                    return value

>>>>>>> gitlab-backend/master
    for match in _REGISTRY_PARTNER_LINE_RE.finditer(text_in or ""):
        left = str(match.group(1) or "").strip()
        right = str(match.group(2) or "").strip()
        left_low = left.lower()
        if not left or not right:
            continue
        if left_low in _REGISTRY_SKIP_KEYS:
            continue
        if left_low.startswith("http") or "2026-" in left_low:
            continue
        if right.lower().startswith(("http://", "https://")):
            continue
        value = _normalize_company_name(right)
        if value:
            return value
<<<<<<< HEAD
=======
    for line in lines:
        low = line.lower().strip(" .,:;|")
        if low in _REGISTRY_SKIP_KEYS:
            continue
        if low.startswith(("http://", "https://")) or "2026-" in low:
            continue
        if _URL_RE.search(line):
            continue
        value = _normalize_company_name(line)
        if value:
            return value
>>>>>>> gitlab-backend/master
    return ""


def _extract_registry_partner_source_url(text_in: str) -> str:
    lines = [line.strip() for line in str(text_in or "").splitlines() if line.strip()]
<<<<<<< HEAD
    preferred_labels = ("резюме", "https://firecode.ru/cv")
=======
    preferred_labels = (
        "ссылка на бенч",
        "бенч",
        "bench",
        "резюме",
        "resume",
        "cv",
        "ссылка на резюме",
        "https://firecode.ru/cv",
    )
>>>>>>> gitlab-backend/master
    fallback_urls: list[str] = []

    for line in lines:
        if ":" not in line:
            urls = _URL_RE.findall(line)
<<<<<<< HEAD
            fallback_urls.extend(urls)
=======
            fallback_urls.extend(url for url in urls if _is_supported_partner_source_url(url))
>>>>>>> gitlab-backend/master
            continue

        left, right = line.split(":", 1)
        label = left.strip().lower()
        value = right.strip()
        urls = _URL_RE.findall(value)
        if not urls:
            continue
<<<<<<< HEAD
        if any(marker in label for marker in preferred_labels):
            return urls[0]
        fallback_urls.extend(urls)
=======
        supported_urls = [url for url in urls if _is_supported_partner_source_url(url)]
        if any(marker in label for marker in preferred_labels) and supported_urls:
            return supported_urls[0]
        fallback_urls.extend(supported_urls)
>>>>>>> gitlab-backend/master

    return fallback_urls[0] if fallback_urls else ""


<<<<<<< HEAD
=======
def _is_supported_partner_source_url(url: str) -> bool:
    return classify_url(url) in {
        "google_sheet",
        "google_doc",
        "google_drive_file",
        "yandex_disk_public",
        "direct_pdf",
        "direct_docx",
        "direct_xlsx",
        "direct_csv",
        "direct_txt",
    }


>>>>>>> gitlab-backend/master
def _normalize_company_name(v: str) -> str:
    s = (v or "").strip()
    s = re.sub(r"\s{2,}", " ", s)
    s = s.strip(" .,:;|")
<<<<<<< HEAD
    low = s.lower()
    if not s:
        return ""
    if low in _INVALID_COMPANY_VALUES:
        return ""
=======
    s = re.sub(r"(?i)^свободные\s+разработчики\s+компании\s+", "", s).strip(" \"'«»")
    s = re.sub(r"(?i)^bench\s+", "", s).strip(" \"'«»")
    low = s.lower()
    if not s:
        return ""
    alias_key = re.sub(r"^https?://", "", low).split("/", 1)[0]
    alias_key = alias_key.removeprefix("www.")
    alias_key = re.sub(r"\.(ru|com|net|org|tech|dev|io)$", "", alias_key)
    alias_key = re.sub(r"[_\-]+", " ", alias_key).strip()
    alias_key_compact = alias_key.replace(" ", "")
    if alias_key in BENCH_PARTNER_CANONICAL_NAMES:
        return BENCH_PARTNER_CANONICAL_NAMES[alias_key]
    if alias_key_compact in BENCH_PARTNER_CANONICAL_NAMES:
        return BENCH_PARTNER_CANONICAL_NAMES[alias_key_compact]
    if low in _INVALID_COMPANY_VALUES:
        return ""
    if re.fullmatch(r"[a-z0-9.-]+\.(ru|com|net|org|tech|dev|io)", low, flags=re.IGNORECASE):
        return ""
>>>>>>> gitlab-backend/master
    if "руб/час" in low or "₽" in low:
        return ""
    if "сбер" in low or "sber" in low:
        return "Сбер"
    if "лемана" in low:
        return "Лемана Про"
    if len(s) < 2:
        return ""
    return s
<<<<<<< HEAD
=======


def is_known_bench_partner_name(value: str) -> bool:
    return _normalize_company_name(value) in BENCH_PARTNER_CANONICAL_NAME_SET


def resolve_known_bench_partner_name_by_url(value: str) -> str:
    raw_value = str(value or "").strip()
    url_key = re.sub(r"^https?://", "", raw_value, flags=re.IGNORECASE).split("?", 1)[0].split("#", 1)[0].rstrip("/").lower()
    if url_key in BENCH_PARTNER_NAME_BY_SOURCE_URL_KEY:
        return BENCH_PARTNER_NAME_BY_SOURCE_URL_KEY[url_key]
    match = re.search(r"/spreadsheets/d/([^/?#]+)", str(value or ""), flags=re.IGNORECASE)
    if not match:
        return ""
    return BENCH_PARTNER_NAME_BY_GOOGLE_SHEET_ID.get(match.group(1), "")


def known_bench_partner_source_ids_for_name(value: str) -> list[str]:
    partner_name = _normalize_company_name(str(value or "").strip())
    if not partner_name:
        return []
    normalized_partner_name = _normalize_company_name(partner_name).lower()
    return [
        source_id
        for source_id, name in BENCH_PARTNER_NAME_BY_GOOGLE_SHEET_ID.items()
        if _normalize_company_name(name).lower() == normalized_partner_name
    ]


def _db_safe_text(value: str | None, *, max_len: int) -> str | None:
    if value is None:
        return None
    text_value = str(value).strip()
    if not text_value:
        return ""
    try:
        return text_value.encode("cp1251", errors="ignore").decode("cp1251").strip()[:max_len]
    except Exception:
        return text_value[:max_len]
>>>>>>> gitlab-backend/master
