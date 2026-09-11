from backend.app.api.schemas import MatchingRebuildResponse


def test_matching_rebuild_response_exposes_job_id():
    payload = MatchingRebuildResponse(
        status="queued",
        matching_rebuild_background_started=True,
        matching_rebuild_job_id="11111111-1111-1111-1111-111111111111",
    )
    dumped = payload.model_dump()
    assert dumped["matching_rebuild_job_id"] == "11111111-1111-1111-1111-111111111111"
    assert dumped["status"] == "queued"


def test_matching_rebuild_is_a_supported_job_kind():
    from app.use_cases.jobs import _JOB_KINDS

    assert "matching_rebuild" in _JOB_KINDS


def test_morning_health_notify_is_a_supported_job_kind():
    from app.use_cases.jobs import _JOB_KINDS, _RECURRING_JOB_KINDS

    assert "morning_health_notify" in _JOB_KINDS
    assert "morning_health_notify" in _RECURRING_JOB_KINDS


def test_reactivate_table_specialists_skips_legacy_own_registry_without_live_registry():
    import inspect

    from app.use_cases import entities as entities_use_cases

    source = inspect.getsource(entities_use_cases.reactivate_table_specialists)
    assert "external_kind, '') = 'own_registry'" in source.replace('"', "'")
    assert "bench_origin', '') <> 'own'" in source.replace('"', "'")
    assert "'own_registry', 'partner_sheet'" not in source
    assert "_specialist_has_cv_sql" in source


def test_hide_specialists_without_cv_hides_active_rows_and_drops_matches(monkeypatch):
    from app.use_cases import entities as entities_use_cases

    statements: list[str] = []

    class _Result:
        rowcount = 5

    class _Connection:
        def execute(self, statement, *args, **kwargs):
            statements.append(str(statement))
            return _Result()

    class _Begin:
        def __enter__(self):
            return _Connection()

        def __exit__(self, exc_type, exc, traceback):
            return False

    class _Engine:
        def begin(self):
            return _Begin()

    monkeypatch.setattr(entities_use_cases, "ensure_specialist_extra_columns", lambda engine: None)
    result = entities_use_cases.hide_specialists_without_cv(_Engine())

    assert result["hidden"] == 5
    joined = "\n".join(statements)
    assert "status = 'hidden'" in joined
    assert "DELETE FROM matches" in joined
    assert "resume_url" in joined
    assert "резюме" in joined



def test_telegram_vacancy_import_prioritizes_new_messages():
    from backend.app.api.routes import admin

    source = admin.__file__
    text = open(source, encoding="utf-8").read()
    assert "THEN 1" in text
    assert "ELSE 0" in text
    assert "extra_channels" in text
    assert "DEFAULT_TELEGRAM_VACANCY_CHANNELS" in text


def test_full_refresh_reads_complete_telegram_window():
    from backend.app.api.routes import admin

    assert admin.TELEGRAM_REFRESH_BACKFILL_LIMIT >= 2000
    assert admin.TELEGRAM_VACANCY_LOAD_BACKFILL_DAYS == 14
    assert admin.TELEGRAM_REFRESH_IMPORT_LIMIT >= 20000
    assert admin.TELEGRAM_VACANCY_LOAD_TIMEOUT_SEC >= 1800
    assert admin.FULL_REFRESH_IMPORT_LIMIT >= 20000
    assert len(admin.DEFAULT_TELEGRAM_VACANCY_CHANNELS) >= 25
    source = open(admin.__file__, encoding="utf-8").read()
    assert "LIMIT :limit OFFSET :offset" in source
    assert "hide_unmapped_vacancies" in source
    assert "reactivate_table_specialists" in source
    assert "hide_specialists_without_cv" in source
    assert "hide_unmapped_specialists" not in source
    assert "_run_complete_telegram_backfill" in source
    assert "CAST(:backfill_days AS integer)" in source
    assert "raw.message_date >=" in source
    compact = source.replace(" ", "")
    assert 'pipeline_stage="inbox"' in compact
    assert "include_existing=bool(vacancy_reset_summary.get(\"done\"))" in compact
    assert "selected_messages<total_cap" in compact
    assert "exclude_keys" in compact
    assert "attempted_keys" in compact
    assert '"offset":0' in compact
    assert "or not include_existing" not in source
    marker = 'reason="full_refresh_keeps_existing_vacancies_until_import_finishes"'
    section = compact[compact.find(marker) : compact.find(marker) + 1600]
    assert section.find('pipeline_stage="inbox"') < section.find("older_than=inbox_cutoff")


def test_daily_full_refresh_uses_complete_import_limit():
    from app.use_cases import jobs

    source = open(jobs.__file__, encoding="utf-8").read()
    assert 'FULL_REFRESH_DAILY_LIMIT", "20000"' in source
    assert "daily_08_msk" in source


def test_telegram_vacancy_load_publishes_new_items_to_inbox():
    from backend.app.api.routes import admin

    source = open(admin.__file__, encoding="utf-8").read().replace(" ", "")
    assert 'include_existing=False,pipeline_stage="inbox"' in source
    assert "older_than=inbox_cutoff" in source
    marker = "force_from_latest=True"
    section = source[source.find(marker) : source.find(marker) + 1200]
    assert section.find('pipeline_stage="inbox"') < section.find("older_than=inbox_cutoff")


def test_telegram_soft_channel_errors_do_not_block_successful_import():
    from backend.app.api.routes import admin

    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": [
                "telegram_default_channel_failed: https://t.me/+abc: database is locked",
                "telegram_default_channel_failed: https://t.me/+xyz: Connection to Telegram failed 5 time(s)",
            ],
            "default_channels_configured": 25,
            "telegram_backfill_channels": 10,
            "telegram_backfill_saved_messages": 40,
            "selected_messages": 20,
            "imported_vacancies": 5,
        }
    )
    assert blocker is None


def test_unreachable_backfill_is_a_warning_when_vacancies_were_imported():
    from backend.app.api.routes import admin

    errors: list[str] = []
    admin._append_refresh_sanity_warnings(
        errors,
        reset_vacancies=True,
        telegram_backfill_channels=0,
        telegram_backfill_saved_messages=0,
        telegram_selected_messages=120,
        telegram_imported_vacancies=7,
    )

    assert len(errors) == 1
    assert "telegram_backfill_channels_unreachable" in errors[0]
    assert admin._telegram_vacancy_load_blocker(
        {
            "errors": errors,
            "default_channels_configured": 25,
            "telegram_backfill_channels": 0,
            "telegram_backfill_saved_messages": 0,
            "selected_messages": 120,
            "imported_vacancies": 7,
        }
    ) is None


def test_unreachable_backfill_still_fails_when_nothing_was_imported():
    from backend.app.api.routes import admin

    errors: list[str] = []
    admin._append_refresh_sanity_warnings(
        errors,
        reset_vacancies=True,
        telegram_backfill_channels=0,
        telegram_backfill_saved_messages=0,
        telegram_selected_messages=0,
        telegram_imported_vacancies=0,
    )

    assert len(errors) == 1
    assert "telegram_backfill_no_channels" in errors[0]
    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": errors,
            "default_channels_configured": 25,
            "telegram_backfill_channels": 0,
            "telegram_backfill_saved_messages": 0,
            "selected_messages": 0,
            "imported_vacancies": 0,
        }
    )
    assert blocker is not None
    assert "telegram_backfill_no_channels" in blocker


def test_busy_telegram_session_does_not_fail_a_successful_import():
    from backend.app.api.routes import admin

    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": [
                "telegram_backfill_failed: telegram_session_busy: database is locked",
                "telegram_backfill_channel_failed: https://t.me/+abc: TimeoutError",
            ],
            "default_channels_configured": 25,
            "telegram_backfill_channels": 0,
            "telegram_backfill_saved_messages": 0,
            "selected_messages": 40,
            "imported_vacancies": 3,
        }
    )

    assert blocker is None


def test_collector_connect_retries_only_on_locked_session():
    import asyncio

    from backend.app.api.routes import admin

    class _Collector:
        def __init__(self, failures, error):
            self.failures = failures
            self.error = error
            self.attempts = 0

        async def _connect_authorized_client(self, *, wait=True):
            self.attempts += 1
            if self.attempts <= self.failures:
                raise self.error

    recovering = _Collector(2, RuntimeError("database is locked"))
    asyncio.run(admin._connect_collector_with_retry(recovering, attempts=3))
    assert recovering.attempts == 3

    unauthorized = _Collector(3, RuntimeError("Telegram session is not authorized"))
    try:
        asyncio.run(admin._connect_collector_with_retry(unauthorized, attempts=3))
    except RuntimeError as exc:
        assert "not authorized" in str(exc)
    else:
        raise AssertionError("ошибка авторизации не должна повторяться")
    assert unauthorized.attempts == 1

    always_locked = _Collector(9, RuntimeError("database is locked"))
    try:
        asyncio.run(admin._connect_collector_with_retry(always_locked, attempts=2))
    except RuntimeError as exc:
        assert "telegram_session_busy" in str(exc)
    else:
        raise AssertionError("исчерпание попыток должно приводить к ошибке")
    assert always_locked.attempts == 2


def test_stale_collector_is_reported_instead_of_a_parsing_error():
    """Коллектор молчит — импорту нечего разбирать, и ошибка должна говорить именно это."""
    from backend.app.api.routes import admin

    counters = {
        "errors": [],
        "default_channels_configured": 25,
        "telegram_backfill_channels": 3,
        "telegram_backfill_saved_messages": 0,
        "selected_messages": 11,
        "imported_vacancies": 0,
    }

    stale = admin._telegram_vacancy_load_blocker(counters, newest_message_age_days=13.2)
    assert stale is not None
    assert "telegram_collector_stale" in stale
    assert "13.2 days old" in stale

    fresh = admin._telegram_vacancy_load_blocker(counters, newest_message_age_days=0.4)
    assert fresh is None

    unknown_age = admin._telegram_vacancy_load_blocker(counters)
    assert unknown_age is None


def test_import_no_vacancies_warning_does_not_block_a_read_telegram_run():
    from backend.app.api.routes import admin

    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": [
                "telegram_import_no_vacancies: Telegram messages were read, but no active vacancies were imported"
            ],
            "default_channels_configured": 25,
            "telegram_backfill_channels": 3,
            "telegram_backfill_saved_messages": 12,
            "selected_messages": 11,
            "imported_vacancies": 0,
        },
        newest_message_age_days=0.2,
    )

    assert blocker is None


def test_stale_collector_does_not_fail_a_run_that_imported_vacancies():
    from backend.app.api.routes import admin

    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": [],
            "default_channels_configured": 25,
            "telegram_backfill_channels": 3,
            "telegram_backfill_saved_messages": 0,
            "selected_messages": 11,
            "imported_vacancies": 2,
        },
        newest_message_age_days=13.2,
    )

    assert blocker is None


def test_blocked_forms_and_missing_attachments_do_not_fail_a_successful_import():
    """Отдельные посты с forms.gle / пропавшим xlsx не должны валить весь refresh."""
    from backend.app.api.routes import admin

    blocker = admin._telegram_vacancy_load_blocker(
        {
            "errors": [
                "https://forms.gle/abc -> RuntimeError: URL blocked by allowlist/security",
                "telegram_message_import_failed:https://t.me/c/1/2: [Errno 2] No such file or directory: "
                "'storage/telegram/-1001/2/file.xlsx'",
                "storage/telegram/-1001/2/file.xlsx -> attachment missing (FileNotFoundError: ...)",
            ],
            "default_channels_configured": 25,
            "telegram_backfill_channels": 5,
            "telegram_backfill_saved_messages": 40,
            "selected_messages": 20,
            "imported_vacancies": 7,
        }
    )

    assert blocker is None


def test_missing_telegram_attachment_falls_back_to_message_text(tmp_path):
    from app.use_cases.imports import _build_telegram_units

    missing = tmp_path / "gone.xlsx"
    units, statuses = _build_telegram_units(
        raw_text="Вакансия: Python-разработчик, ставка 3000",
        attachment_path=str(missing),
        attachment_name="gone.xlsx",
        attachment_mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        source_fetcher=None,
        fetch_external_links=False,
    )

    assert len(units) == 1
    assert units[0]["source_type"] == "telegram_message"
    assert "Python-разработчик" in units[0]["text"]
    assert any("attachment missing" in status for status in statuses)


def test_stale_collector_replaces_the_no_channels_warning():
    from backend.app.api.routes import admin

    errors: list[str] = []
    admin._append_refresh_sanity_warnings(
        errors,
        reset_vacancies=True,
        telegram_backfill_channels=0,
        telegram_backfill_saved_messages=0,
        telegram_selected_messages=0,
        telegram_imported_vacancies=0,
        newest_message_age_days=13.2,
    )

    assert len(errors) == 1
    assert "telegram_collector_stale" in errors[0]
    assert "telegram_backfill_no_channels" not in errors[0]


def test_newest_message_age_survives_a_broken_database():
    from backend.app.api.routes import admin

    class _BrokenEngine:
        def begin(self):
            raise RuntimeError("database is locked")

    assert admin._newest_telegram_message_age_days(_BrokenEngine()) is None
    assert admin._telegram_collector_stale_error(None) is None
    assert admin._telegram_collector_stale_error(1.0) is None
    assert admin._telegram_collector_stale_error(5.0) is not None


def test_empty_telegram_payload_is_skipped_without_an_error():
    from app.use_cases.imports import process_telegram_import

    summary = process_telegram_import(
        "job-empty",
        engine=object(),
        repo=object(),
        ollama=object(),
        source_fetcher=None,
        payload={"channel_id": 1, "message_id": 2, "raw_text": "", "attachment_path": None},
    )

    assert summary.skipped == 1
    assert summary.errors == []


def test_realtime_telegram_ingest_targets_inbox():
    from app.collectors.tg_collector import collector

    source = open(collector.__file__, encoding="utf-8").read().replace(" ", "")
    assert '"pipeline_stage":"inbox"' in source
    assert '"forced_type":"VACANCY"' not in source
