from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from sqlalchemy import text


def _fallback_activity_rows(*, today: date | None = None, days: int = 7) -> list[dict[str, object]]:
    end = today or date.today()
    rows: list[dict[str, object]] = []
    for index in range(days):
        day = end - timedelta(days=days - index - 1)
        rows.append({
            "day_key": day.isoformat(),
            "label": day.strftime("%d.%m"),
            "bench": 0,
            "vacancies": 0,
        })
    return rows


def dashboard_activity_from_rows(
    rows: list[dict[str, Any]],
    *,
    today: date | None = None,
    days: int = 7,
) -> dict[str, list[object]]:
    raw_rows = rows or _fallback_activity_rows(today=today, days=days)
    labels: list[str] = []
    bench_values: list[int] = []
    vacancy_values: list[int] = []
    for row in raw_rows:
        label = str(row.get("label") or "")
        if not label:
            try:
                label = date.fromisoformat(str(row.get("day_key") or "")).strftime("%d.%m")
            except ValueError:
                label = str(row.get("day_key") or "")
        labels.append(label)
        bench_values.append(int(row.get("bench") or 0))
        vacancy_values.append(int(row.get("vacancies") or 0))
    return {"labels": labels, "bench": bench_values, "vacancies": vacancy_values}


def load_dashboard_activity(engine, *, days: int = 7) -> dict[str, list[object]]:
    safe_days = max(1, min(int(days or 7), 31))
    query = text(
        """
        WITH bounds AS (
          SELECT (NOW() AT TIME ZONE 'Europe/Moscow')::date AS today
        ),
        day_series AS (
          SELECT generate_series(
            bounds.today - ((:days - 1) * INTERVAL '1 day'),
            bounds.today,
            INTERVAL '1 day'
          )::date AS day
          FROM bounds
        ),
        bench_daily AS (
          SELECT (s.created_at AT TIME ZONE 'Europe/Moscow')::date AS day, COUNT(*) AS cnt
          FROM specialists s
          CROSS JOIN bounds
          WHERE status = 'active'
            AND (expires_at IS NULL OR expires_at > NOW())
            AND (s.created_at AT TIME ZONE 'Europe/Moscow')::date >= bounds.today - ((:days - 1) * INTERVAL '1 day')
          GROUP BY (s.created_at AT TIME ZONE 'Europe/Moscow')::date
        ),
        vacancy_daily AS (
          SELECT (v.created_at AT TIME ZONE 'Europe/Moscow')::date AS day, COUNT(*) AS cnt
          FROM vacancies v
          CROSS JOIN bounds
          WHERE status = 'active'
            AND (expires_at IS NULL OR expires_at > NOW())
            AND (v.created_at AT TIME ZONE 'Europe/Moscow')::date >= bounds.today - ((:days - 1) * INTERVAL '1 day')
          GROUP BY (v.created_at AT TIME ZONE 'Europe/Moscow')::date
        )
        SELECT
          to_char(ds.day, 'YYYY-MM-DD') AS day_key,
          to_char(ds.day, 'DD.MM') AS label,
          COALESCE(b.cnt, 0) AS bench,
          COALESCE(v.cnt, 0) AS vacancies
        FROM day_series ds
        LEFT JOIN bench_daily b ON b.day = ds.day
        LEFT JOIN vacancy_daily v ON v.day = ds.day
        ORDER BY ds.day ASC
        """
    )
    with engine.begin() as connection:
        rows = [dict(row) for row in connection.execute(query, {"days": safe_days}).mappings().all()]
    return dashboard_activity_from_rows(rows, days=safe_days)
