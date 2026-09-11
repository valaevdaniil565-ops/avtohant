from app.use_cases.imports import (
    OUR_FUNNEL_PARTNER_NAME,
    _import_matching_enabled,
    _units_from_text,
    _use_fast_vacancy_parse,
    build_manual_run_source_meta,
    is_manual_run_import,
)


def test_manual_run_source_meta_marks_funnel_and_author():
    meta = build_manual_run_source_meta(
        {"classifier_source": "forced"},
        added_by_name="Жаворонков А.",
        added_by_user_id="user-1",
    )

    assert meta["manual_run"] is True
    assert meta["partner_company"] == OUR_FUNNEL_PARTNER_NAME
    assert meta["partner_name"] == OUR_FUNNEL_PARTNER_NAME
    assert meta["source_display"] == "Ручной прогон"
    assert meta["added_by_name"] == "Жаворонков А."
    assert meta["added_by_user_id"] == "user-1"
    assert meta["added_at"]


def test_manual_run_import_detects_legacy_job_id_and_flag():
    assert is_manual_run_import("manual_run_vacancy") is True
    assert is_manual_run_import("random-uuid", manual_run=True) is True
    assert is_manual_run_import("random-uuid") is False


def test_units_from_text_keeps_forced_vacancy_as_one_unit():
    text = "Python developer\nStack: Python, Django\nRate: 2700"
    units = _units_from_text(text, forced_type="VACANCY")

    assert len(units) == 1
    assert units[0]["text"] == text
    assert units[0]["source_type"] == "web_text"


def test_manual_run_skips_llm_parse_and_import_matching():
    assert _use_fast_vacancy_parse(is_manual_run=True, kind="text") is True
    assert _use_fast_vacancy_parse(is_manual_run=False, kind="text") is False
    assert _import_matching_enabled("text", forced_type="VACANCY", manual_run=True) is False
    assert _import_matching_enabled("text", forced_type="VACANCY", manual_run=False) is True
    assert _import_matching_enabled("telegram", forced_type="VACANCY", manual_run=False) is False
