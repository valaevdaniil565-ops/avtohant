"""Ждёт, когда новый образ действительно поднимется в проде.

Прямого доступа к сервису нет, поэтому ловим перезапуск по базе: у контейнеров
пересоздаются подключения, и время старта самого свежего из них прыгает вперёд.
Дальше проверяем правило нового кода — активные записи без резюме должны уйти
в скрытые при следующем импорте.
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
MY_VPN_ADDRESS = "192.168.189.38"

# Сколько соединение должно прожить, чтобы его сброс считался заменой контейнера.
# Периодические задачи в этом проекте ходят в базу раз в 15 минут.
LONG_LIVED_MINUTES = 25


def snapshot(engine) -> dict:
    with engine.begin() as c:
        # Пул пересоздаёт отдельные соединения постоянно, поэтому «самое свежее»
        # подключение ни о чём не говорит. Перезапуск контейнера видно по тому,
        # что у его адреса пропадают все старые соединения, то есть самое раннее
        # время старта прыгает вперёд.
        now = c.execute(text("SELECT NOW()")).scalar()
        containers = c.execute(
            text(
                """
                SELECT host(client_addr) AS addr, MIN(backend_start) AS oldest_start
                FROM pg_stat_activity
                WHERE datname = 'autorecruiter'
                  AND client_addr IS NOT NULL
                  AND host(client_addr) <> :mine
                GROUP BY addr
                """
            ),
            {"mine": MY_VPN_ADDRESS},
        ).fetchall()
        row = c.execute(
            text(
                """
                SELECT COUNT(*) AS connections
                FROM pg_stat_activity
                WHERE datname = 'autorecruiter'
                  AND (client_addr IS NULL OR host(client_addr) <> :mine)
                """
            ),
            {"mine": MY_VPN_ADDRESS},
        ).fetchone()
        counts = c.execute(
            text(
                """
                SELECT
                  COUNT(*) FILTER (WHERE status = 'active') AS active,
                  COUNT(*) FILTER (WHERE status = 'hidden') AS hidden
                FROM specialists
                """
            )
        ).fetchone()
        job = c.execute(
            text(
                """
                SELECT kind, status, started_at, finished_at
                FROM jobs ORDER BY started_at DESC NULLS LAST LIMIT 1
                """
            )
        ).fetchone()
    return {
        "now": now,
        "containers": {r.addr: r.oldest_start for r in containers},
        "connections": row.connections,
        "active": counts.active,
        "hidden": counts.hidden,
        "job": job,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--interval", type=int, default=20)
    args = parser.parse_args()

    engine = create_engine(URL, connect_args={"connect_timeout": 15})
    state = snapshot(engine)
    print(
        f"НАБЛЮДАЮ: контейнеров {len(state['containers'])}, подключений {state['connections']}, "
        f"активных {state['active']}, скрытых {state['hidden']}",
        flush=True,
    )
    for addr, oldest in sorted(state["containers"].items()):
        print(f"    {addr}  работает с {str(oldest)[:19]}", flush=True)

    deadline = time.monotonic() + args.minutes * 60
    while time.monotonic() < deadline:
        time.sleep(args.interval)
        try:
            fresh = snapshot(engine)
        except Exception as exc:
            print(f"СБОЙ ОПРОСА: {type(exc).__name__}: {str(exc)[:120]}", flush=True)
            continue

        if fresh["connections"] == 0 and state["connections"] > 0:
            print("СЕРВИС ОТКЛЮЧИЛСЯ ОТ БАЗЫ — похоже, идёт замена контейнера", flush=True)
        if fresh["connections"] > 0 and state["connections"] == 0:
            print("СЕРВИС СНОВА НА СВЯЗИ", flush=True)

        # Если VPN отваливался, опрос молчал и судить об изменениях нельзя:
        # берём свежий снимок за точку отсчёта и ждём следующего цикла.
        gap_seconds = (fresh["now"] - state["now"]).total_seconds()
        if gap_seconds > 3 * args.interval:
            print(
                f"ПРОПУСК ОПРОСА {gap_seconds / 60:.0f} мин (обрыв связи с базой) — "
                f"беру состояние заново, чтобы не выдать ложный перезапуск",
                flush=True,
            )
            state = fresh
            continue

        # Периодические задачи держат соединение недолго и закрывают его, поэтому
        # у них самое раннее время старта уезжает вперёд каждый цикл. Настоящую
        # замену образа выдаёт только сброс долгоживущего соединения.
        restarted = []
        for addr, oldest in fresh["containers"].items():
            previous = state["containers"].get(addr)
            if previous is None:
                print(f"НОВЫЙ КОНТЕЙНЕР {addr}: работает с {str(oldest)[:19]}", flush=True)
                continue
            if oldest <= previous:
                continue
            # Считаем от времени прошлого опроса, а не от текущего: иначе любой
            # пропуск опроса раздувает возраст соединения и выдаёт ложный перезапуск.
            lifetime_minutes = (state["now"] - previous).total_seconds() / 60
            if lifetime_minutes >= LONG_LIVED_MINUTES:
                restarted.append((addr, previous, oldest, lifetime_minutes))
            else:
                print(
                    f"    (соединения {addr} обновились, прожив {lifetime_minutes:.0f} мин — "
                    f"это периодическая задача, не замена образа)",
                    flush=True,
                )

        for addr, previous, oldest, lifetime_minutes in restarted:
            print(
                f"КОНТЕЙНЕР ПЕРЕЗАПУЩЕН {addr}: сброшено соединение, прожившее "
                f"{lifetime_minutes / 60:.1f} ч, теперь работает с {str(oldest)[:19]} — приехал новый образ",
                flush=True,
            )

        for addr in state["containers"]:
            if addr not in fresh["containers"]:
                print(f"КОНТЕЙНЕР {addr} ПРОПАЛ — его гасят под замену", flush=True)

        if (state["active"], state["hidden"]) != (fresh["active"], fresh["hidden"]):
            print(
                f"СПЕЦИАЛИСТЫ: активных {state['active']}->{fresh['active']}, "
                f"скрытых {state['hidden']}->{fresh['hidden']}",
                flush=True,
            )
            if fresh["hidden"] > state["hidden"] + 50:
                print("    это ожидаемый признак нового кода: записи без резюме уходят из пула", flush=True)

        old_job, new_job = state["job"], fresh["job"]
        if new_job is not None and (old_job is None or new_job.started_at != old_job.started_at):
            print(f"НОВЫЙ ПРОГОН: {new_job.kind} [{new_job.status}] {str(new_job.started_at)[:19]}", flush=True)

        state = fresh

    print("НАБЛЮДЕНИЕ ЗАВЕРШЕНО", flush=True)


if __name__ == "__main__":
    main()
