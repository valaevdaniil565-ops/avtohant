<<<<<<< HEAD
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

def make_engine(database_url: str) -> Engine:
    return create_engine(database_url, pool_pre_ping=True)
=======
import os

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except (TypeError, ValueError):
        return default


def make_engine(database_url: str) -> Engine:
    connect_args = {}
    if database_url.startswith(("postgresql://", "postgresql+psycopg://", "postgresql+psycopg2://")):
        connect_args["connect_timeout"] = max(2, _env_int("DB_CONNECT_TIMEOUT", 5))
    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=max(1, _env_int("DB_POOL_SIZE", 10)),
        max_overflow=max(0, _env_int("DB_MAX_OVERFLOW", 20)),
        pool_timeout=max(5, _env_int("DB_POOL_TIMEOUT", 10)),
        pool_recycle=max(60, _env_int("DB_POOL_RECYCLE", 900)),
        connect_args=connect_args,
    )
>>>>>>> gitlab-backend/master
