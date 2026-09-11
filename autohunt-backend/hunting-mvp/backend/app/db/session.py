from __future__ import annotations

from collections.abc import Generator
from functools import lru_cache
<<<<<<< HEAD

from sqlalchemy import text
=======
from typing import Callable, TypeVar

from sqlalchemy import text
from sqlalchemy.exc import OperationalError, TimeoutError as SQLAlchemyTimeoutError
>>>>>>> gitlab-backend/master
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.db.engine import make_engine
from app.db.repo import Repo
from backend.app.core.config import get_backend_settings

<<<<<<< HEAD
=======
T = TypeVar("T")

>>>>>>> gitlab-backend/master

@lru_cache(maxsize=1)
def get_engine() -> Engine:
    settings = get_backend_settings()
    return make_engine(settings.database_url)


@lru_cache(maxsize=1)
def get_session_factory() -> sessionmaker[Session]:
    return sessionmaker(bind=get_engine(), autoflush=False, autocommit=False, future=True)


def get_db_session() -> Generator[Session, None, None]:
    session = get_session_factory()()
    try:
        yield session
    finally:
        session.close()


@lru_cache(maxsize=1)
def get_repo() -> Repo:
<<<<<<< HEAD
    settings = get_backend_settings()
    return Repo(settings.database_url)
=======
    return Repo(get_engine())


def dispose_db_connections() -> None:
    get_engine().dispose()


def run_with_db_retry(operation: Callable[[], T], *, attempts: int = 2) -> T:
    last_error: Exception | None = None
    for attempt in range(max(1, attempts)):
        try:
            return operation()
        except (OperationalError, SQLAlchemyTimeoutError) as exc:
            last_error = exc
            if attempt >= attempts - 1:
                break
            dispose_db_connections()
    if last_error is not None:
        raise last_error
    return operation()
>>>>>>> gitlab-backend/master


def bootstrap_db() -> None:
    with get_engine().begin() as connection:
        connection.execute(text("SELECT 1"))


def ping_db() -> bool:
    with get_engine().begin() as connection:
        return connection.execute(text("SELECT 1")).scalar_one() == 1
