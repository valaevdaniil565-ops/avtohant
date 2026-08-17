from backend.app.api.routes.imports import _summary_from_result
from backend.app.api.schemas import HideBySourceResponse, ImportSummaryResponse


def test_import_summary_ignores_extra_result_fields():
    summary = _summary_from_result(
        {
            "vacancies": 2,
            "specialists": 1,
            "skipped": 3,
            "hidden": 0,
            "errors": ["bad row"],
            "entity_refs": [
                {"entity_type": "vacancy", "entity_id": "v1", "extra": "ignored"},
                {"entity_type": "unknown", "entity_id": "x"},
                "broken",
            ],
            "window_start": "not-an-import-field",
        }
    )

    assert isinstance(summary, ImportSummaryResponse)
    assert summary.vacancies == 2
    assert summary.specialists == 1
    assert summary.skipped == 3
    assert summary.errors == ["bad row"]
    assert len(summary.entity_refs) == 1
    assert summary.entity_refs[0].entity_id == "v1"


def test_import_summary_handles_empty_and_malformed_result():
    empty = _summary_from_result({})
    assert empty.vacancies == 0
    assert empty.entity_refs == []

    malformed = _summary_from_result({"errors": "boom", "vacancies": None})
    assert malformed.errors == ["boom"]
    assert malformed.vacancies == 0


def test_hide_by_source_response_includes_hidden_entities():
    payload = HideBySourceResponse(source_ref="https://t.me/c/1/2", matched_sources=2, hidden_entities=2)
    dumped = payload.model_dump()
    assert dumped["hidden_entities"] == 2
    assert dumped["matched_sources"] == 2
