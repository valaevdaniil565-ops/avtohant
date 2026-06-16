from app.pipeline import _normalize_money_number as normalize_pipeline_money_number
from app.use_cases.extraction import structured_rate


def test_decimal_zero_rate_is_not_scaled_by_fraction():
    assert normalize_pipeline_money_number("2300.00") == 2300
    assert normalize_pipeline_money_number("2300,00") == 2300
    assert structured_rate("2300.00") == 2300


def test_thousands_separator_is_preserved_for_three_digit_groups():
    assert normalize_pipeline_money_number("350.000") == 350000
    assert structured_rate("2 300") == 2300
