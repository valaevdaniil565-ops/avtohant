"""Prune own-bench specialists that are no longer in the Yandex sheet.

Matching is resume-URL based (name alone is not enough). Duplicate cards that
share the same sheet resume keep the newest specialist only.

Dry-run by default. Pass --apply to hide extras and deactivate stale registry rows.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

from app.integrations.mcp_source_fetcher.client import MCPSourceFetcherClient
from app.services.app_settings import OWN_BENCH_LEGACY_PUBLIC_URL
from app.services.own_specialists import _extract_registry_resume_url

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )

NAME_RE = re.compile(r"Имя:\s*([^\n]+)", re.I)
RESUME_RE = re.compile(r"https?://disk\.360\.yandex\.ru/[^\s]+", re.I)


def _name_from_text(value: str) -> str:
    match = NAME_RE.search(value or "")
    return (match.group(1).strip() if match else "")


def _resumes_from_text(value: str) -> set[str]:
    return {m.rstrip(".,);]") for m in RESUME_RE.findall(value or "")}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    engine = create_engine(URL, pool_pre_ping=True)
    os.environ.setdefault("SOURCE_FETCHER_TIMEOUT_S", "120")
    client = MCPSourceFetcherClient()
    fetched = client.fetch_url(OWN_BENCH_LEGACY_PUBLIC_URL)
    if not fetched.ok:
        raise SystemExit(f"fetch failed: {fetched.error}")
    print(f"sheet rows: {len(fetched.items or [])}")

    keep_resumes: set[str] = set()
    for idx, item in enumerate(fetched.items or [], start=1):
        raw = (getattr(item, "text", "") or "").strip()
        meta = dict(getattr(item, "metadata", {}) or {})
        resume = _extract_registry_resume_url(meta, raw)
        if resume:
            keep_resumes.add(resume)
        keep_resumes |= _resumes_from_text(raw)
        print(f"SHEET {idx:02d} name={_name_from_text(raw)!r} resume={resume!r}")

    with engine.begin() as c:
        rows = c.execute(
            text(
                """
                SELECT
                  s.id::text AS id,
                  s.public_id,
                  s.role,
                  s.updated_at,
                  LEFT(COALESCE(s.description, ''), 300) AS description,
                  LEFT(COALESCE(s.original_text, ''), 300) AS original_text,
                  (
                    SELECT string_agg(DISTINCT COALESCE(r.raw_text, ''), E'\\n---\\n')
                    FROM own_specialists_registry r
                    WHERE r.specialist_id = s.id AND r.is_active
                  ) AS raw_text
                FROM specialists s
                WHERE COALESCE(s.status, 'active') <> 'hidden'
                  AND (
                    COALESCE(s.is_internal, FALSE)
                    OR EXISTS (
                      SELECT 1 FROM own_specialists_registry r
                      WHERE r.specialist_id = s.id AND r.is_active
                    )
                  )
                ORDER BY s.updated_at DESC NULLS LAST, s.public_id DESC
                """
            )
        ).mappings().all()

    keep_ids: list[str] = []
    hide_ids: list[str] = []
    claimed_resumes: set[str] = set()
    for row in rows:
        blob = "\n".join(
            [
                row["description"] or "",
                row["original_text"] or "",
                row["raw_text"] or "",
            ]
        )
        name = _name_from_text(blob)
        resumes = _resumes_from_text(blob)
        matched_resumes = resumes & keep_resumes
        # Newest specialist wins if several cards share the same sheet resume.
        unused = matched_resumes - claimed_resumes
        matched = bool(unused)
        if matched:
            claimed_resumes |= matched_resumes
            keep_ids.append(row["id"])
            marker = "KEEP"
        else:
            hide_ids.append(row["id"])
            marker = "HIDE"
        print(
            f"{marker} public_id={row['public_id']} role={row['role']} name={name!r} "
            f"resume_hit={bool(matched_resumes)} claimed_dup={bool(matched_resumes) and not unused}"
        )

    print(f"\nkeep={len(keep_ids)} hide={len(hide_ids)} sheet={len(fetched.items or [])} apply={args.apply}")
    if not args.apply:
        return
    if len(keep_ids) < 5:
        raise SystemExit("refusing to apply: too few keep matches")

    with engine.begin() as c:
        hidden = c.execute(
            text(
                """
                UPDATE specialists
                SET status = 'hidden',
                    is_internal = FALSE,
                    updated_at = NOW()
                WHERE id::text = ANY(:ids)
                  AND status <> 'hidden'
                """
            ),
            {"ids": hide_ids},
        ).rowcount
        deactivated = c.execute(
            text(
                """
                UPDATE own_specialists_registry
                SET is_active = FALSE,
                    last_error = 'hidden_registry_row',
                    parse_status = 'ignored',
                    updated_at = NOW()
                WHERE specialist_id::text = ANY(:ids)
                  AND is_active = TRUE
                """
            ),
            {"ids": hide_ids},
        ).rowcount
        dupes = c.execute(
            text(
                """
                WITH ranked AS (
                  SELECT
                    registry_key,
                    specialist_id,
                    ROW_NUMBER() OVER (
                      PARTITION BY specialist_id
                      ORDER BY updated_at DESC NULLS LAST, registry_key
                    ) AS rn
                  FROM own_specialists_registry
                  WHERE is_active = TRUE
                    AND specialist_id IS NOT NULL
                )
                UPDATE own_specialists_registry r
                SET is_active = FALSE,
                    last_error = COALESCE(NULLIF(r.last_error, ''), 'duplicate_registry_row'),
                    updated_at = NOW()
                FROM ranked
                WHERE r.registry_key = ranked.registry_key
                  AND ranked.rn > 1
                """
            )
        ).rowcount
        active_left = c.execute(
            text(
                """
                SELECT COUNT(DISTINCT specialist_id)
                FROM own_specialists_registry
                WHERE is_active AND specialist_id IS NOT NULL
                """
            )
        ).scalar()
        visible_own = c.execute(
            text(
                """
                SELECT COUNT(*)
                FROM specialists s
                WHERE COALESCE(s.status, 'active') <> 'hidden'
                  AND COALESCE(s.is_internal, FALSE)
                """
            )
        ).scalar()

    print(
        f"hidden_specialists={hidden} deactivated_registry={deactivated} "
        f"dupes_collapsed={dupes} active_specialists_left={active_left} visible_internal={visible_own}"
    )


if __name__ == "__main__":
    main()
