"""Ждёт новых прогонов в таблице jobs и печатает их появление и завершение.

Нужен, чтобы следить за обновлением со стороны базы: HTTP-порт приложения из
сети разработчика недоступен.

  python scripts/poll_jobs.py --minutes 40
"""

import argparse
import os
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))
os.environ.setdefault("BOT_TOKEN", "1:test")
os.environ.setdefault("DATABASE_URL", "postgresql://x/y")

from sqlalchemy import create_engine, text

URL = os.getenv("RECOMPUTE_DATABASE_URL")
if not URL:
    raise SystemExit(
        "RECOMPUTE_DATABASE_URL is required (a real DB connection string -- "
        "the DATABASE_URL default above is just a placeholder for settings import)"
    )


def snapshot(engine) -> dict:
    with engine.begin() as c:
        rows = c.execute(text("""
            SELECT id::text AS id, kind, status, started_at, finished_at,
                   ROUND(EXTRACT(EPOCH FROM (COALESCE(finished_at, NOW()) - started_at))::numeric, 0) AS secs,
                   error
            FROM jobs
            WHERE started_at > NOW() - INTERVAL '3 hours'
            ORDER BY started_at
        """)).fetchall()
        counts = c.execute(text("""
            SELECT
              (SELECT COUNT(*) FROM vacancies) AS vacancies,
              (SELECT COUNT(*) FROM vacancies WHERE pipeline_stage = 'inbox') AS inbox,
              (SELECT MAX(message_date) FROM tg_messages_raw) AS newest_message,
              (SELECT COUNT(*) FROM matches) AS matches
        """)).fetchone()
    return {
        "jobs": {row.id: row for row in rows},
        "counts": counts,
    }


def describe(row) -> str:
    return f"{row.kind} [{row.status}] {row.secs}s"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=40)
    parser.add_argument("--interval", type=int, default=20)
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    state = snapshot(engine)
    print(f"НАБЛЮДАЮ: известных прогонов за 3 часа {len(state['jobs'])}, "
          f"вакансий {state['counts'].vacancies}, во «Новых» {state['counts'].inbox}", flush=True)

    deadline = time.monotonic() + args.minutes * 60
    while time.monotonic() < deadline:
        time.sleep(args.interval)
        try:
            fresh = snapshot(engine)
        except Exception as exc:
            print(f"СБОЙ ОПРОСА: {type(exc).__name__}: {str(exc)[:120]}", flush=True)
            continue

        for job_id, row in fresh["jobs"].items():
            known = state["jobs"].get(job_id)
            if known is None:
                print(f"НОВЫЙ ПРОГОН: {describe(row)} начат {str(row.started_at)[:19]}", flush=True)
            elif known.status != row.status or (known.finished_at is None and row.finished_at):
                print(f"ПРОГОН ЗАВЕРШЁН: {describe(row)}", flush=True)
                if row.error:
                    print(f"    ошибка: {str(row.error)[:200]}", flush=True)

        before, after = state["counts"], fresh["counts"]
        if (before.vacancies, before.inbox, before.matches) != (after.vacancies, after.inbox, after.matches):
            print(
                f"ДАННЫЕ ИЗМЕНИЛИСЬ: вакансий {before.vacancies}->{after.vacancies}, "
                f"во «Новых» {before.inbox}->{after.inbox}, совпадений {before.matches}->{after.matches}",
                flush=True,
            )
        if before.newest_message != after.newest_message:
            print(f"КОЛЛЕКТОР ОЖИЛ: свежее сообщение {after.newest_message}", flush=True)

        state = fresh

    print("НАБЛЮДЕНИЕ ЗАВЕРШЕНО", flush=True)


if __name__ == "__main__":
    main()
