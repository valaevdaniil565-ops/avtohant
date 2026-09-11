from app.use_cases.imports import _talentix_has_allowed_label


def test_talentix_import_allows_only_target_labels():
    assert _talentix_has_allowed_label(
        {"structured_fields": {"talentix_labels": "Резерв тёплый"}},
        "",
    )
    assert _talentix_has_allowed_label(
        {"row_map": {"Статус": "Проверенный"}},
        "",
    )
    assert not _talentix_has_allowed_label(
        {"structured_fields": {"talentix_labels": "Отказ / архив"}},
        "",
    )
