from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from app.services.app_settings import (
    DIGEST_DELIVERY_ENABLED_KEY,
    DIGEST_JOB_ENABLED_KEY,
    DIGEST_SCHEDULE_HOUR_KEY,
    DIGEST_SCHEDULE_MINUTE_KEY,
    OWN_BENCH_SOURCE_URL_KEY,
    PARTNER_BENCH_SOURCE_URLS_KEY,
    PARTNER_COMPANIES_SOURCE_URL_KEY,
    PARTNER_COMPANIES_REGISTRY_DEFAULT_URL,
    ROLE_DICTIONARY_KEY,
    get_effective_setting,
    get_setting_row,
    set_setting,
)
from app.services.audit_log import write_audit_event
from app.services.role_catalog import load_role_dictionary, save_role_dictionary
from app.use_cases.entities import get_managed_entity, hide_managed_entity, list_managed_entities, count_managed_entities, update_managed_entity
from backend.app.api.schemas import (
    ManagedEntityItem,
    ManagedEntityListResponse,
    ManagedEntityMutationResponse,
    ManagedEntityUpdateRequest,
    RoleDictionaryItem,
    RoleDictionaryResponse,
    RoleDictionaryUpdateRequest,
    SettingItem,
    SettingsResponse,
    SettingsUpdateRequest,
    SettingsUpdateResponse,
)
from backend.app.db.session import get_engine

router = APIRouter()

_SETTINGS_DEFAULTS: dict[str, tuple[str, str, str]] = {
    OWN_BENCH_SOURCE_URL_KEY: ("OWN_BENCH_SOURCE_URL", "", "db"),
    PARTNER_COMPANIES_SOURCE_URL_KEY: ("PARTNER_COMPANIES_SOURCE_URL", PARTNER_COMPANIES_REGISTRY_DEFAULT_URL, "db_or_env"),
    PARTNER_BENCH_SOURCE_URLS_KEY: ("", "[]", "db"),
    DIGEST_SCHEDULE_HOUR_KEY: ("DIGEST_SCHEDULE_HOUR", "16", "db_or_env"),
    DIGEST_SCHEDULE_MINUTE_KEY: ("DIGEST_SCHEDULE_MINUTE", "0", "db_or_env"),
    DIGEST_JOB_ENABLED_KEY: ("DIGEST_JOB_ENABLED", "true", "db_or_env"),
    DIGEST_DELIVERY_ENABLED_KEY: ("DIGEST_DELIVERY_ENABLED", "false", "db_or_env"),
    ROLE_DICTIONARY_KEY: ("", "[]", "db"),
}


def _read_setting_item(engine, key: str) -> SettingItem:
    env_name, default_value, _ = _SETTINGS_DEFAULTS[key]
    row = get_setting_row(engine, key)
    if row:
        return SettingItem(key=key, value=str(row["value"]), source="db", updated_at=row.get("updated_at"))
    return SettingItem(
        key=key,
        value=get_effective_setting(engine, key, env_name, default_value),
        source="default" if not default_value else "env_or_default",
        updated_at=None,
    )


@router.get("", response_model=SettingsResponse)
def get_settings() -> SettingsResponse:
    engine = get_engine()
    return SettingsResponse(items=[_read_setting_item(engine, key) for key in _SETTINGS_DEFAULTS])


@router.put("", response_model=SettingsUpdateResponse)
def update_settings(payload: SettingsUpdateRequest) -> SettingsUpdateResponse:
    engine = get_engine()
    updated: list[SettingItem] = []
    for item in payload.items:
        if item.key not in _SETTINGS_DEFAULTS:
            continue
        set_setting(engine, item.key, item.value)
        updated.append(_read_setting_item(engine, item.key))
    if updated:
        write_audit_event(
            engine,
            event_type="settings.updated",
            entity_type="settings",
            payload={"keys": [item.key for item in updated]},
        )
    return SettingsUpdateResponse(updated=updated)


@router.get("/role-dictionary", response_model=RoleDictionaryResponse)
def get_role_dictionary() -> RoleDictionaryResponse:
    items = [RoleDictionaryItem(**item) for item in load_role_dictionary(get_engine())]
    return RoleDictionaryResponse(items=items)


@router.put("/role-dictionary", response_model=RoleDictionaryResponse)
def update_role_dictionary(payload: RoleDictionaryUpdateRequest) -> RoleDictionaryResponse:
    engine = get_engine()
    stored = save_role_dictionary(engine, [item.model_dump() for item in payload.items])
    write_audit_event(
        engine,
        event_type="settings.role_dictionary.updated",
        entity_type="settings",
        payload={"count": len(stored)},
    )
    return RoleDictionaryResponse(items=[RoleDictionaryItem(**item) for item in stored])


@router.get("/entities", response_model=ManagedEntityListResponse)
def list_settings_entities(
    entity_type: str = Query(pattern="^(vacancy|specialist)$"),
    bench_scope: str = Query(default="all", pattern="^(all|own|partner)$"),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> ManagedEntityListResponse:
    items = [
        ManagedEntityItem(**item)
        for item in list_managed_entities(get_engine(), entity_type=entity_type, bench_scope=bench_scope, limit=limit, offset=offset)
    ]
    total = count_managed_entities(get_engine(), entity_type=entity_type, bench_scope=bench_scope)
    return ManagedEntityListResponse(items=items, total=total, limit=limit, offset=offset)


@router.patch("/entities/{entity_type}/{entity_id}", response_model=ManagedEntityMutationResponse)
def patch_settings_entity(entity_type: str, entity_id: str, payload: ManagedEntityUpdateRequest) -> ManagedEntityMutationResponse:
    if entity_type not in {"vacancy", "specialist"}:
        raise HTTPException(status_code=404, detail="entity_type_not_supported")
    engine = get_engine()
    item = update_managed_entity(engine, entity_type=entity_type, entity_id=entity_id, payload=payload.model_dump(exclude_none=True))
    if item is None:
        raise HTTPException(status_code=404, detail="entity_not_found")
    write_audit_event(
        engine,
        event_type="settings.entity.updated",
        entity_type=entity_type,
        entity_id=entity_id,
        payload=payload.model_dump(exclude_none=True),
    )
    return ManagedEntityMutationResponse(status="ok", item=ManagedEntityItem(**item))


@router.delete("/entities/{entity_type}/{entity_id}", response_model=ManagedEntityMutationResponse)
def delete_settings_entity(entity_type: str, entity_id: str) -> ManagedEntityMutationResponse:
    if entity_type not in {"vacancy", "specialist"}:
        raise HTTPException(status_code=404, detail="entity_type_not_supported")
    engine = get_engine()
    hidden = hide_managed_entity(engine, entity_type=entity_type, entity_id=entity_id)
    if hidden is None:
        raise HTTPException(status_code=404, detail="entity_not_found")
    write_audit_event(
        engine,
        event_type="settings.entity.hidden",
        entity_type=entity_type,
        entity_id=entity_id,
        payload={"status": "hidden"},
    )
    return ManagedEntityMutationResponse(status="ok", item=ManagedEntityItem(**hidden))
