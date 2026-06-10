from app.use_cases.matching import MATCH_SCORE_WEIGHTS, _final_business_score, _score_breakdown


def test_score_breakdown_contributions_match_final_score_formula():
    scores = {
        "primary_score": 1.0,
        "stack_score": 0.5,
        "secondary_score": 0.25,
        "grade_score": 1.0,
        "rate_score": 0.0,
        "location_score": 1.0,
        "semantic_score": 0.8,
    }

    final_score = _final_business_score(**scores)
    breakdown = _score_breakdown(**scores)
    contribution_sum = round(sum(breakdown["contributions"].values()), 4)

    assert breakdown["weights"] == MATCH_SCORE_WEIGHTS
    assert contribution_sum == final_score
    assert breakdown["labels"]["primary_score"] == "роль/направление"
