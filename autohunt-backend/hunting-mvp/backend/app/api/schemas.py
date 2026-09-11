from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class SourceTraceItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None
    chat_title: Optional[str] = None
    sender_id: Optional[int] = None
    sender_name: Optional[str] = None
    message_url: Optional[str] = None
    external_url: Optional[str] = None
    external_kind: Optional[str] = None
    external_locator: Optional[str] = None
    source_type: Optional[str] = None
    raw_text: Optional[str] = None
    source_meta: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


<<<<<<< HEAD
=======
class AuthUser(BaseModel):
    id: str
    email: str
    full_name: str
    role: str
    is_active: bool = True
    created_at: Optional[datetime] = None
    last_login_at: Optional[datetime] = None


class AuthLoginRequest(BaseModel):
    email: str
    password: str


class AuthRegisterRequest(BaseModel):
    email: str
    password: str
    full_name: str = ""


class AuthLoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_at: datetime
    user: AuthUser


class AuthMeResponse(BaseModel):
    user: AuthUser


class AuthLogoutResponse(BaseModel):
    status: str


class AuthRegisterResponse(BaseModel):
    status: str
    user: AuthUser


class AuthUserListResponse(BaseModel):
    items: list[AuthUser]
    total: int


class AuthUserUpdateRequest(BaseModel):
    full_name: Optional[str] = None
    role: Optional[Literal["admin", "user"]] = None
    is_active: Optional[bool] = None


class AuthUserMutationResponse(BaseModel):
    status: str
    user: AuthUser


>>>>>>> gitlab-backend/master
class EntitySourceResponse(BaseModel):
    entity_type: Literal["vacancy", "specialist"]
    entity_id: str
    items: list[SourceTraceItem]


class EntityBase(BaseModel):
<<<<<<< HEAD
    id: str
=======
    model_config = ConfigDict(extra="ignore")

    id: str
    title: Optional[str] = None
>>>>>>> gitlab-backend/master
    role: str
    canonical_role: Optional[str] = None
    role_alias: Optional[str] = None
    role_dictionary_id: Optional[str] = None
    role_mapped: bool = False
    stack: list[str] = Field(default_factory=list)
    grade: Optional[str] = None
    experience_years: Optional[int] = None
    rate_min: Optional[int] = None
    rate_max: Optional[int] = None
    currency: Optional[str] = None
    location: Optional[str] = None
    description: Optional[str] = None
    original_text: Optional[str] = None
    status: Optional[str] = None
    published_at: Optional[datetime] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    expires_at: Optional[datetime] = None
    source_url: Optional[str] = None
    source_display: Optional[str] = None
    source_meta: dict[str, Any] = Field(default_factory=dict)
    chat_title: Optional[str] = None
    sender_name: Optional[str] = None


class VacancyItem(EntityBase):
    company: Optional[str] = None
    is_strategic: Optional[bool] = None
<<<<<<< HEAD
    close_reason: Optional[str] = None
    closed_at: Optional[datetime] = None
=======
    deadline_at: Optional[datetime] = None
    close_reason: Optional[str] = None
    closed_at: Optional[datetime] = None
    pipeline_stage: Optional[str] = None
>>>>>>> gitlab-backend/master


class SpecialistItem(EntityBase):
    is_internal: Optional[bool] = None
<<<<<<< HEAD
    hired_at: Optional[datetime] = None
=======
    is_own_bench_source: Optional[bool] = None
    hired_at: Optional[datetime] = None
    match_count: int = 0
    public_id: Optional[int] = None
    name: Optional[str] = None
>>>>>>> gitlab-backend/master


class VacancyListResponse(BaseModel):
    items: list[VacancyItem]
    total: int
    limit: int
    offset: int


class SpecialistListResponse(BaseModel):
    items: list[SpecialistItem]
    total: int
    limit: int
    offset: int


<<<<<<< HEAD
=======
class SpecialistTotalsResponse(BaseModel):
    all: int
    own: int
    partner: int


>>>>>>> gitlab-backend/master
class VacancyDetailResponse(BaseModel):
    item: VacancyItem
    sources: list[SourceTraceItem]


class SpecialistDetailResponse(BaseModel):
    item: SpecialistItem
    sources: list[SourceTraceItem]


class MatchScoreComponents(BaseModel):
<<<<<<< HEAD
=======
    primary_score: float = 0.0
    stack_score: float = 0.0
>>>>>>> gitlab-backend/master
    semantic_score: float
    secondary_score: float
    grade_score: float
    rate_score: float
    location_score: float
    final_score: float
    stack_overlap: list[str] = Field(default_factory=list)
<<<<<<< HEAD
=======
    breakdown: dict[str, Any] = Field(default_factory=dict)
>>>>>>> gitlab-backend/master


class MatchHit(BaseModel):
    id: str
    role: str
    stack: list[str] = Field(default_factory=list)
    grade: Optional[str] = None
    rate_min: Optional[int] = None
    rate_max: Optional[int] = None
    currency: Optional[str] = None
    location: Optional[str] = None
    is_internal: Optional[bool] = None
    is_own_bench_source: Optional[bool] = None
    source_url: Optional[str] = None
    source_display: Optional[str] = None
    score: float
    score_components: MatchScoreComponents


class MatchListResponse(BaseModel):
    entity_type: Literal["vacancy", "specialist"]
    entity_id: str
    items: list[MatchHit]
    total: int


<<<<<<< HEAD
=======
class VacancyMatchStartResponse(BaseModel):
    entity_type: Literal["vacancy"] = "vacancy"
    entity_id: str
    job_id: str
    status: str
    items: list[MatchHit] = Field(default_factory=list)
    total: int = 0
    progress: int = 0
    matched_so_far: int = 0
    async_mode: bool = True
    phase: Optional[str] = None


>>>>>>> gitlab-backend/master
class ManualRunRequest(BaseModel):
    mode: Literal["vacancy", "bench"]
    text: str
    limit: int = Field(default=10, ge=1, le=50)
    rate: Optional[int] = Field(default=None, ge=0)


class ManualRunItem(BaseModel):
    id: str
    title: str
    display_name: Optional[str] = None
    role_label: Optional[str] = None
    subtitle: Optional[str] = None
    meta: Optional[str] = None
    source_url: Optional[str] = None
    identity_hint: Optional[str] = None
    reference: Optional[str] = None
    tags: list[str] = Field(default_factory=list)
    overlap: list[str] = Field(default_factory=list)
    score: int = 0
<<<<<<< HEAD
=======
    score_explanation: Optional[str] = None
    score_components: dict[str, Any] = Field(default_factory=dict)
>>>>>>> gitlab-backend/master
    kind_label: str
    source_bucket: Optional[str] = None
    source_bucket_label: Optional[str] = None


class ManualRunSection(BaseModel):
    id: str
    title: str
    empty_text: str
    items: list[ManualRunItem] = Field(default_factory=list)


class ManualRunResponse(BaseModel):
    mode: Literal["vacancy", "bench"]
    title: str
    description: str
    matched_profile: Optional[str] = None
<<<<<<< HEAD
=======
    manual_import_job_id: Optional[str] = None
    imported_vacancies: int = 0
    import_status: Optional[str] = None
>>>>>>> gitlab-backend/master
    items: list[ManualRunItem] = Field(default_factory=list)
    sections: list[ManualRunSection] = Field(default_factory=list)


class TextImportRequest(BaseModel):
    text: str
    forced_type: Optional[Literal["VACANCY", "BENCH"]] = None
<<<<<<< HEAD
    bench_origin: Optional[Literal["own", "partner"]] = None
=======
    bench_origin: Optional[Literal["own", "partner", "talentix"]] = None
>>>>>>> gitlab-backend/master


class UrlImportRequest(BaseModel):
    url: str
    forced_type: Optional[Literal["VACANCY", "BENCH"]] = None
<<<<<<< HEAD
    bench_origin: Optional[Literal["own", "partner"]] = None
=======
    bench_origin: Optional[Literal["own", "partner", "talentix"]] = None
>>>>>>> gitlab-backend/master


class HideBySourceRequest(BaseModel):
    source_ref: str


class ImportEntityRef(BaseModel):
    entity_type: Literal["vacancy", "specialist"]
    entity_id: str


class ImportSummaryResponse(BaseModel):
    vacancies: int = 0
    specialists: int = 0
<<<<<<< HEAD
=======
    new_specialists: int = 0
    changed_specialists: int = 0
    deleted_specialists: int = 0
>>>>>>> gitlab-backend/master
    skipped: int = 0
    hidden: int = 0
    errors: list[str] = Field(default_factory=list)
    entity_refs: list[ImportEntityRef] = Field(default_factory=list)


class ImportJobAcceptedResponse(BaseModel):
    job_id: str
    status: str


class ImportImmediateResponse(BaseModel):
    status: str
    summary: ImportSummaryResponse


class ImportJobStatusResponse(BaseModel):
    job_id: str
    kind: str
    status: str
    submitted_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    error: Optional[str] = None
    summary: ImportSummaryResponse


class ImportJobListResponse(BaseModel):
    items: list[ImportJobStatusResponse]


class JobStatusResponse(BaseModel):
    job_id: str
    kind: str
    status: str
    submitted_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    error: Optional[str] = None
    result: dict[str, Any] = Field(default_factory=dict)


class JobListItemResponse(JobStatusResponse):
    attempts: int = 0
    max_attempts: int = 0
    available_at: Optional[datetime] = None


class JobListResponse(BaseModel):
    items: list[JobListItemResponse]
    total: int
    limit: int
    kind: Optional[str] = None
    status: Optional[str] = None


class JobRetryResponse(BaseModel):
    job_id: str
    status: str


class HideBySourceResponse(BaseModel):
    source_ref: str
    matched_sources: int


class ExportSaveRequest(BaseModel):
    filename: str
    columns: list[str] = Field(default_factory=list)
    rows: list[list[str]] = Field(default_factory=list)


class ExportSaveResponse(BaseModel):
    status: str
    filename: str
    path: str
    rows: int


<<<<<<< HEAD
=======
class ExportSheetRequest(BaseModel):
    title: str
    columns: list[str] = Field(default_factory=list)
    rows: list[list[Any]] = Field(default_factory=list)


class ExportXlsxRequest(BaseModel):
    filename: str
    sheets: list[ExportSheetRequest] = Field(default_factory=list)
    columns: list[str] = Field(default_factory=list)
    rows: list[list[Any]] = Field(default_factory=list)


>>>>>>> gitlab-backend/master
class OwnBenchStatusPayload(BaseModel):
    last_success_at: Optional[str] = None
    last_success_label: Optional[str] = None
    last_error: Optional[str] = None
    stats: dict[str, Any] = Field(default_factory=dict)
    active_rows: Optional[int] = None
    empty_text: str


class OwnBenchStatusResponse(BaseModel):
    status: str
    sync: OwnBenchStatusPayload


class SettingItem(BaseModel):
    key: str
    value: str
    source: str
    updated_at: Optional[datetime] = None


class SettingsResponse(BaseModel):
    items: list[SettingItem]


class SettingUpdateItem(BaseModel):
    key: str
    value: str


class SettingsUpdateRequest(BaseModel):
    items: list[SettingUpdateItem]


class SettingsUpdateResponse(BaseModel):
    updated: list[SettingItem]


class RoleDictionaryItem(BaseModel):
    id: str
    label: str
    aliases: list[str] = Field(default_factory=list)


class RoleDictionaryResponse(BaseModel):
    items: list[RoleDictionaryItem]


class RoleDictionaryUpdateRequest(BaseModel):
    items: list[RoleDictionaryItem]


class ManagedEntityItem(BaseModel):
    id: str
    entity_type: Literal["vacancy", "specialist"]
    title: str
    role: str
    canonical_role: Optional[str] = None
    grade: Optional[str] = None
    rate: Optional[str] = None
    location: Optional[str] = None
    owner: Optional[str] = None
    status: Optional[str] = None
    source_url: Optional[str] = None
    source_display: Optional[str] = None
    is_internal: Optional[bool] = None
    updated_at: Optional[datetime] = None


class ManagedEntityListResponse(BaseModel):
    items: list[ManagedEntityItem]
    total: int
    limit: int
    offset: int


class ManagedEntityUpdateRequest(BaseModel):
    title: Optional[str] = None
    role: Optional[str] = None
    grade: Optional[str] = None
    location: Optional[str] = None
    status: Optional[str] = None
    company: Optional[str] = None
    owner: Optional[str] = None
    rate_min: Optional[int] = None
    rate_max: Optional[int] = None
    currency: Optional[str] = None
    is_internal: Optional[bool] = None


class ManagedEntityMutationResponse(BaseModel):
    status: str
    item: ManagedEntityItem


class AuditEventItem(BaseModel):
    id: str
    event_type: str
    actor: str
    entity_type: Optional[str] = None
    entity_id: Optional[str] = None
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class AuditListResponse(BaseModel):
    items: list[AuditEventItem]
    total: int
    limit: int


class DigestSectionItem(BaseModel):
    id: str
    role: Optional[str] = None
    grade: Optional[str] = None
    stack: list[str] = Field(default_factory=list)
    location: Optional[str] = None
    status: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    url: Optional[str] = None
    source_display: Optional[str] = None


class DigestPreviewResponse(BaseModel):
    window_start: datetime
    window_end: datetime
    new_vacancies: list[DigestSectionItem]
    updated_vacancies: list[DigestSectionItem]
    new_specialists: list[DigestSectionItem]
    updated_specialists: list[DigestSectionItem]


class AdminOverviewResponse(BaseModel):
    status: str
    database: str
    counts: dict[str, int] = Field(default_factory=dict)
    jobs: dict[str, int] = Field(default_factory=dict)
    own_bench: dict[str, Any] = Field(default_factory=dict)
<<<<<<< HEAD
=======
    activity: dict[str, Any] = Field(default_factory=dict)
>>>>>>> gitlab-backend/master
    recent_imports: list[dict[str, Any]] = Field(default_factory=list)
    recent_sources: list[dict[str, Any]] = Field(default_factory=list)


class TelegramChannelItem(BaseModel):
<<<<<<< HEAD
    telegram_id: int
    title: str
    username: Optional[str] = None
=======
    telegram_id: Optional[int] = None
    title: str
    username: Optional[str] = None
    channel_ref: Optional[str] = None
>>>>>>> gitlab-backend/master
    source_kind: Literal["chat", "channel", "vacancy", "bench"] = "chat"
    is_active: bool = True
    last_message_id: int = 0
    added_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


class TelegramChannelUpsertRequest(BaseModel):
    telegram_id: Optional[int] = None
    title: Optional[str] = None
    username: Optional[str] = None
    channel_ref: Optional[str] = None
    source_kind: Literal["chat", "channel", "vacancy", "bench"] = "chat"
    is_active: bool = True


class TelegramChannelListResponse(BaseModel):
    items: list[TelegramChannelItem]


class TelegramImportResponse(BaseModel):
    status: str
<<<<<<< HEAD
=======
    load_vacancies_job_id: Optional[str] = None
    load_vacancies_background_started: bool = False
>>>>>>> gitlab-backend/master
    selected_messages: int = 0
    imported_vacancies: int = 0
    skipped: int = 0
    hidden: int = 0
<<<<<<< HEAD
=======
    default_channels_configured: int = 0
    default_channels_ensured: int = 0
    telegram_backfill_channels: int = 0
    telegram_backfill_saved_messages: int = 0
    closed_vacancies: int = 0
    processed_vacancies: int = 0
    updated_matches: int = 0
    removed_matches: int = 0
    replaced_matches: int = 0
    matching_rebuild_started: bool = False
    promoted_inbox_vacancies: int = 0
>>>>>>> gitlab-backend/master
    errors: list[str] = Field(default_factory=list)
    entity_refs: list[ImportEntityRef] = Field(default_factory=list)


<<<<<<< HEAD
class MatchingRebuildResponse(BaseModel):
    status: str
    processed_vacancies: int = 0
    updated_matches: int = 0
=======
class TestInboxVacancyResponse(BaseModel):
    status: str
    vacancy_id: Optional[str] = None
    pipeline_stage: str = "inbox"
    source_title: str = "Matcher Test Inbox"
    imported_vacancies: int = 0
    errors: list[str] = Field(default_factory=list)


class MatchingRebuildResponse(BaseModel):
    status: str
    matching_rebuild_background_started: bool = False
    matching_rebuild_job_id: Optional[str] = None
    processed_vacancies: int = 0
    updated_matches: int = 0
    removed_matches: int = 0
    replaced_matches: int = 0
>>>>>>> gitlab-backend/master


class FullRefreshResponse(BaseModel):
    status: str
<<<<<<< HEAD
    telegram_selected_messages: int = 0
    telegram_imported_vacancies: int = 0
    closed_vacancies: int = 0
    stale_matches_removed: int = 0
    processed_vacancies: int = 0
    updated_matches: int = 0
    own_bench_job_id: Optional[str] = None
    partner_sync_job_id: Optional[str] = None
=======
    full_refresh_job_id: Optional[str] = None
    full_refresh_background_started: bool = False
    vacancy_reset_done: bool = False
    vacancy_reset_skipped: bool = False
    tg_raw_messages: int = 0
    reset_vacancies: int = 0
    reset_vacancy_sources: int = 0
    reset_matches: int = 0
    telegram_selected_messages: int = 0
    telegram_backfill_channels: int = 0
    telegram_backfill_saved_messages: int = 0
    telegram_imported_vacancies: int = 0
    closed_vacancies: int = 0
    hidden_unmapped_vacancies: int = 0
    hidden_unmapped_specialists: int = 0
    restored_table_specialists: int = 0
    stale_matches_removed: int = 0
    processed_vacancies: int = 0
    updated_matches: int = 0
    removed_matches: int = 0
    replaced_matches: int = 0
    matching_rebuild_started: bool = False
    own_bench_job_id: Optional[str] = None
    partner_sync_job_id: Optional[str] = None
    promoted_inbox_vacancies: int = 0
>>>>>>> gitlab-backend/master
    errors: list[str] = Field(default_factory=list)


class VacancyStatusReconcileResponse(BaseModel):
    status: str
    processed_vacancies: int = 0
    closed_vacancies: int = 0
<<<<<<< HEAD
=======
    deleted_vacancies: int = 0
>>>>>>> gitlab-backend/master


class PartnerBenchSourceItem(BaseModel):
    name: str
    source_url: str
    registry_url: Optional[str] = None


class PartnerBenchSourceListResponse(BaseModel):
    items: list[PartnerBenchSourceItem]
