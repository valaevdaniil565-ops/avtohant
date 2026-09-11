from __future__ import annotations

import hashlib
import hmac
import logging
import os
import secrets
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import text
from sqlalchemy.exc import OperationalError, TimeoutError as SQLAlchemyTimeoutError

from backend.app.db.session import get_engine

log = logging.getLogger(__name__)

DEFAULT_SESSION_TTL_DAYS = 14
USER_ROLE_ADMIN = "admin"
USER_ROLE_USER = "user"
USER_ROLES = {USER_ROLE_ADMIN, USER_ROLE_USER}
_PASSWORD_ALGORITHM = "pbkdf2_sha256"
_PASSWORD_ITERATIONS = 260_000
_TOKEN_BYTES = 32
_security = HTTPBearer(auto_error=False)
_auth_tables_ready = False


def normalize_user_role(value: Any) -> str:
    role = str(value or "").strip().lower()
    if role in {"admin", "administrator", "админ"}:
        return USER_ROLE_ADMIN
    return USER_ROLE_USER


def ensure_auth_tables(engine) -> None:
    global _auth_tables_ready
    if _auth_tables_ready:
        return
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS app_users (
                  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                  email VARCHAR(255) NOT NULL UNIQUE,
                  full_name VARCHAR(255) NOT NULL DEFAULT '',
                  role VARCHAR(32) NOT NULL DEFAULT 'user',
                  password_hash TEXT NOT NULL,
                  is_active BOOLEAN NOT NULL DEFAULT TRUE,
                  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                  last_login_at TIMESTAMPTZ
                )
                """
            )
        )
        connection.execute(text("CREATE INDEX IF NOT EXISTS idx_app_users_email ON app_users(LOWER(email))"))
        connection.execute(
            text(
                """
                UPDATE app_users
                SET role = 'user', updated_at = now()
                WHERE role IS NULL OR LOWER(role) IN ('', 'recruiter')
                """
            )
        )
        connection.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS app_sessions (
                  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
                  user_id UUID NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
                  token_hash TEXT NOT NULL UNIQUE,
                  user_agent TEXT,
                  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                  expires_at TIMESTAMPTZ NOT NULL,
                  revoked_at TIMESTAMPTZ
                )
                """
            )
        )
        connection.execute(text("CREATE INDEX IF NOT EXISTS idx_app_sessions_user_id ON app_sessions(user_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS idx_app_sessions_token_hash ON app_sessions(token_hash)"))
    _auth_tables_ready = True


def ensure_default_admin_user(engine) -> None:
    email = os.getenv("AUTH_ADMIN_EMAIL", "").strip().lower()
    password = os.getenv("AUTH_ADMIN_PASSWORD", "").strip()
    full_name = os.getenv("AUTH_ADMIN_NAME", "").strip() or "Admin"
    if not email or not password:
        return

    ensure_auth_tables(engine)
    with engine.begin() as connection:
        users_count = int(connection.execute(text("SELECT COUNT(*) FROM app_users")).scalar() or 0)
        if users_count > 0:
            return
        connection.execute(
            text(
                """
                INSERT INTO app_users(email, full_name, role, password_hash)
                VALUES (:email, :full_name, 'admin', :password_hash)
                """
            ),
            {
                "email": email,
                "full_name": full_name,
                "password_hash": hash_password(password),
            },
        )


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), _PASSWORD_ITERATIONS)
    return f"{_PASSWORD_ALGORITHM}${_PASSWORD_ITERATIONS}${salt}${digest.hex()}"


def verify_password(password: str, password_hash: str) -> bool:
    try:
        algorithm, iterations_raw, salt, expected = str(password_hash or "").split("$", 3)
        iterations = int(iterations_raw)
    except ValueError:
        return False
    if algorithm != _PASSWORD_ALGORITHM:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), iterations)
    return hmac.compare_digest(digest.hex(), expected)


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _serialize_user(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row.get("id") or ""),
        "email": str(row.get("email") or ""),
        "full_name": str(row.get("full_name") or ""),
        "role": normalize_user_role(row.get("role")),
        "is_active": bool(row.get("is_active")),
        "created_at": row.get("created_at"),
        "last_login_at": row.get("last_login_at"),
    }


def authenticate_user(engine, *, email: str, password: str, user_agent: str = "") -> dict[str, Any] | None:
    ensure_auth_tables(engine)
    normalized_email = str(email or "").strip().lower()
    if not normalized_email or not password:
        return None
    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                SELECT id, email, full_name, role, password_hash, is_active, created_at, last_login_at
                FROM app_users
                WHERE LOWER(email) = :email
                LIMIT 1
                """
            ),
            {"email": normalized_email},
        ).mappings().first()
        if not row or not bool(row.get("is_active")) or not verify_password(password, str(row.get("password_hash") or "")):
            return None

        token = secrets.token_urlsafe(_TOKEN_BYTES)
        expires_at = datetime.now(timezone.utc) + timedelta(days=DEFAULT_SESSION_TTL_DAYS)
        connection.execute(
            text(
                """
                INSERT INTO app_sessions(user_id, token_hash, user_agent, expires_at)
                VALUES (CAST(:user_id AS uuid), :token_hash, :user_agent, :expires_at)
                """
            ),
            {
                "user_id": str(row["id"]),
                "token_hash": _hash_token(token),
                "user_agent": user_agent[:500],
                "expires_at": expires_at,
            },
        )
        connection.execute(
            text("UPDATE app_users SET last_login_at = now(), updated_at = now() WHERE id = CAST(:user_id AS uuid)"),
            {"user_id": str(row["id"])},
        )
    return {"access_token": token, "token_type": "bearer", "expires_at": expires_at, "user": _serialize_user(dict(row))}


def create_user(
    engine,
    *,
    email: str,
    password: str,
    full_name: str = "",
    role: str = USER_ROLE_USER,
    is_active: bool = True,
) -> dict[str, Any]:
    ensure_auth_tables(engine)
    normalized_email = str(email or "").strip().lower()
    normalized_name = str(full_name or "").strip()
    normalized_role = normalize_user_role(role)
    if not normalized_email or "@" not in normalized_email:
        raise ValueError("invalid_email")
    if len(str(password or "")) < 6:
        raise ValueError("password_too_short")

    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                INSERT INTO app_users(email, full_name, role, password_hash, is_active)
                VALUES (:email, :full_name, :role, :password_hash, :is_active)
                RETURNING id, email, full_name, role, is_active, created_at, last_login_at
                """
            ),
            {
                "email": normalized_email,
                "full_name": normalized_name,
                "role": normalized_role,
                "password_hash": hash_password(password),
                "is_active": bool(is_active),
            },
        ).mappings().first()
    return _serialize_user(dict(row))


def list_users(engine) -> list[dict[str, Any]]:
    ensure_auth_tables(engine)
    with engine.begin() as connection:
        rows = connection.execute(
            text(
                """
                SELECT id, email, full_name, role, is_active, created_at, last_login_at
                FROM app_users
                ORDER BY created_at DESC
                """
            )
        ).mappings().all()
    return [_serialize_user(dict(row)) for row in rows]


def update_user(engine, user_id: str, *, role: str | None = None, is_active: bool | None = None, full_name: str | None = None) -> dict[str, Any] | None:
    ensure_auth_tables(engine)
    updates: list[str] = []
    params: dict[str, Any] = {"user_id": str(user_id)}
    if role is not None:
        updates.append("role = :role")
        params["role"] = normalize_user_role(role)
    if is_active is not None:
        updates.append("is_active = :is_active")
        params["is_active"] = bool(is_active)
    if full_name is not None:
        updates.append("full_name = :full_name")
        params["full_name"] = str(full_name or "").strip()
    if not updates:
        with engine.begin() as connection:
            row = connection.execute(
                text(
                    """
                    SELECT id, email, full_name, role, is_active, created_at, last_login_at
                    FROM app_users
                    WHERE id = CAST(:user_id AS uuid)
                    LIMIT 1
                    """
                ),
                params,
            ).mappings().first()
        return _serialize_user(dict(row)) if row else None

    with engine.begin() as connection:
        row = connection.execute(
            text(
                f"""
                UPDATE app_users
                SET {", ".join(updates)}, updated_at = now()
                WHERE id = CAST(:user_id AS uuid)
                RETURNING id, email, full_name, role, is_active, created_at, last_login_at
                """
            ),
            params,
        ).mappings().first()
    return _serialize_user(dict(row)) if row else None


def get_user_by_token(engine, token: str) -> dict[str, Any] | None:
    token_hash = _hash_token(str(token or "").strip())
    if not token_hash:
        return None
    ensure_auth_tables(engine)
    with engine.begin() as connection:
        row = connection.execute(
            text(
                """
                SELECT u.id, u.email, u.full_name, u.role, u.is_active, u.created_at, u.last_login_at
                FROM app_sessions s
                JOIN app_users u ON u.id = s.user_id
                WHERE s.token_hash = :token_hash
                  AND s.revoked_at IS NULL
                  AND s.expires_at > now()
                  AND u.is_active IS TRUE
                LIMIT 1
                """
            ),
            {"token_hash": token_hash},
        ).mappings().first()
    return _serialize_user(dict(row)) if row else None


def revoke_token(engine, token: str) -> None:
    token_hash = _hash_token(str(token or "").strip())
    if not token_hash:
        return
    ensure_auth_tables(engine)
    with engine.begin() as connection:
        connection.execute(
            text("UPDATE app_sessions SET revoked_at = now() WHERE token_hash = :token_hash AND revoked_at IS NULL"),
            {"token_hash": token_hash},
        )


def extract_bearer_token(credentials: HTTPAuthorizationCredentials | None) -> str:
    if not credentials or credentials.scheme.lower() != "bearer":
        return ""
    return str(credentials.credentials or "").strip()


def require_current_user(
    credentials: HTTPAuthorizationCredentials | None = Depends(_security),
) -> dict[str, Any]:
    token = extract_bearer_token(credentials)
    try:
        user = get_user_by_token(get_engine(), token) if token else None
    except (OperationalError, SQLAlchemyTimeoutError) as exc:
        # audit/PRIORITY.md, К2 -- this ran on every protected route before the
        # token was even checked, so the real SQLAlchemy error text (which can
        # include the DB host/DSN) used to reach any caller, authenticated or
        # not. Log the real error, return a fixed, uninformative detail.
        log.error("Database unavailable while resolving current user: %s", exc)
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="database_unavailable") from exc
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="auth_required",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return user


def require_admin_user(current_user: dict[str, Any] = Depends(require_current_user)) -> dict[str, Any]:
    if normalize_user_role(current_user.get("role")) != USER_ROLE_ADMIN:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="admin_required")
    return current_user


def optional_current_user(request: Request) -> dict[str, Any] | None:
    auth_header = str(request.headers.get("authorization") or "").strip()
    scheme, _, token = auth_header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        return None
    return get_user_by_token(get_engine(), token)
