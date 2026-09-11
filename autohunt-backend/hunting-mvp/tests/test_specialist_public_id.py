from backend.app.api.schemas import SpecialistItem


def test_specialist_item_exposes_public_id():
    item = SpecialistItem(
        id="00000000-0000-0000-0000-000000000001",
        role="QA",
        public_id=12,
        match_count=3,
    )

    payload = item.model_dump()
    assert payload["public_id"] == 12
    assert payload["match_count"] == 3
