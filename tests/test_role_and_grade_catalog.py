from app.services.grade_catalog import normalize_grade
from app.services.role_catalog import get_default_role_dictionary, map_role


def test_role_catalog_maps_qa_manual_with_separator():
    mapped = map_role(
        get_default_role_dictionary(),
        role="",
        description="Primary stack: QA - manual",
        stack=[],
    )

    assert mapped["role_mapped"] is True
    assert mapped["canonical_role"]
    assert "QA" in mapped["canonical_role"]


def test_grade_catalog_allows_only_product_grades():
    assert normalize_grade("Middle+") == "Middle+"
    assert normalize_grade("Senior-") == "Senior-"
    assert normalize_grade("Lead") == "Lead"
    assert normalize_grade("Architect") is None
    assert normalize_grade("Principal") is None
