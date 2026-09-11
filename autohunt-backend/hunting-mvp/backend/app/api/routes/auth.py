from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.exc import IntegrityError, OperationalError, TimeoutError as SQLAlchemyTimeoutError

from app.services.auth import authenticate_user, create_user, extract_bearer_token, list_users, require_admin_user, require_current_user, revoke_token, update_user
from app.services.audit_log import write_audit_event
from app.services.rate_limit import check_login_rate_limit
from backend.app.api.schemas import (
    AuthLoginRequest,
    AuthLoginResponse,
    AuthLogoutResponse,
    AuthMeResponse,
    AuthRegisterRequest,
    AuthRegisterResponse,
    AuthUserListResponse,
    AuthUserMutationResponse,
    AuthUserUpdateRequest,
)
from backend.app.db.session import get_engine, run_with_db_retry


router = APIRouter()
_security = HTTPBearer(auto_error=False)


@router.post("/login", response_model=AuthLoginResponse)
def login(payload: AuthLoginRequest, request: Request) -> AuthLoginResponse:
    # audit/PRIORITY.md, К1 (backend) -- no rate limiting existed anywhere on
    # this route; keyed on client IP + the attempted email (see
    # app/services/rate_limit.py for why both).
    client_ip = str(request.client.host if request.client else "") or "unknown"
    if not check_login_rate_limit(ip=client_ip, email=payload.email):
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="too_many_login_attempts")
    try:
        result = run_with_db_retry(
            lambda: authenticate_user(
                get_engine(),
                email=payload.email,
                password=payload.password,
                user_agent=str(request.headers.get("user-agent") or ""),
            )
        )
    except (OperationalError, SQLAlchemyTimeoutError) as exc:
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"database_unavailable: {exc}") from exc
    if not result:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid_credentials")
    return AuthLoginResponse(**result)


@router.post("/register", response_model=AuthRegisterResponse)
def register(payload: AuthRegisterRequest) -> AuthRegisterResponse:
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="registration_disabled")


@router.post("/users", response_model=AuthRegisterResponse)
def create_user_by_admin(
    payload: AuthRegisterRequest,
    admin_user: dict = Depends(require_admin_user),
) -> AuthRegisterResponse:
    try:
        user = create_user(
            get_engine(),
            email=payload.email,
            password=payload.password,
            full_name=payload.full_name,
            role="user",
            is_active=True,
        )
    except IntegrityError:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="email_already_registered") from None
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    # audit/PRIORITY.md, В6 -- account creation/mutation was the one pair of
    # admin actions (alongside the role/activation change below) that granted
    # or revoked access without leaving a trace in audit_log, unlike almost
    # every other admin mutation in this codebase. Never log the password.
    write_audit_event(
        get_engine(),
        event_type="user.created",
        actor=str(admin_user.get("email") or admin_user.get("id") or "system"),
        entity_type="user",
        entity_id=str(user.get("id") or ""),
        payload={"email": user.get("email"), "role": user.get("role"), "is_active": user.get("is_active")},
    )
    return AuthRegisterResponse(status="ok", user=user)


@router.get("/me", response_model=AuthMeResponse)
def me(current_user: dict = Depends(require_current_user)) -> AuthMeResponse:
    return AuthMeResponse(user=current_user)


@router.post("/logout", response_model=AuthLogoutResponse)
def logout(credentials: HTTPAuthorizationCredentials | None = Depends(_security)) -> AuthLogoutResponse:
    token = extract_bearer_token(credentials)
    if token:
        revoke_token(get_engine(), token)
    return AuthLogoutResponse(status="ok")


@router.get("/users", response_model=AuthUserListResponse)
def users(_: dict = Depends(require_admin_user)) -> AuthUserListResponse:
    items = list_users(get_engine())
    return AuthUserListResponse(items=items, total=len(items))


@router.patch("/users/{user_id}", response_model=AuthUserMutationResponse)
def patch_user(user_id: str, payload: AuthUserUpdateRequest, current_user: dict = Depends(require_admin_user)) -> AuthUserMutationResponse:
    if str(current_user.get("id") or "") == str(user_id) and payload.is_active is False:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="cannot_deactivate_self")
    changes = payload.model_dump(exclude_unset=True)
    item = update_user(get_engine(), user_id, **changes)
    if item is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="user_not_found")
    # audit/PRIORITY.md, В6 -- this is the other of the two admin-only ways to
    # grant/revoke access (role, is_active) that used to leave no audit_log
    # trace. `changes` only ever contains full_name/role/is_active -- no
    # password field on this schema.
    write_audit_event(
        get_engine(),
        event_type="user.updated",
        actor=str(current_user.get("email") or current_user.get("id") or "system"),
        entity_type="user",
        entity_id=str(user_id),
        payload=changes,
    )
    return AuthUserMutationResponse(status="ok", user=item)
