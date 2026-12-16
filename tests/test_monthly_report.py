from decimal import Decimal

from core.monthly_report import fingerprint_of, build_csv, month_sql


def test_hash_ignores_order_and_changes_with_a_sum():
    mg = ("MG", 2, 4, Decimal("10.0"), 4, Decimal("6.0"))
    sp = ("SP", 1, 2, Decimal("5.0"), 2, Decimal("3.0"))
    assert fingerprint_of(build_csv([mg, sp])) == fingerprint_of(build_csv([sp, mg]))
    assert fingerprint_of(build_csv([mg, sp])) != fingerprint_of(build_csv([mg, (*sp[:5], Decimal("3.1"))]))


def test_sun_is_the_mean_energy_of_complete_days_in_kwh():
    assert build_csv([("MG", 1, 48, Decimal("36000.0"), 2, Decimal("48.0"))]).splitlines()[1] == "MG,1,48,5.00,1.000"


def test_state_without_a_complete_day_has_empty_sun():
    assert build_csv([("AC", 1, 4, None, 0, Decimal("0.3"))]).splitlines()[1] == "AC,1,4,,0.075"


def test_december_ends_in_the_next_year():
    assert "< '2025-01-01'" in month_sql("postgres", "dw.measurement m", 2024, 12)
