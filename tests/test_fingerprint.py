from decimal import Decimal

from core.fingerprint import row, summary


def test_same_sum_in_different_scales_gives_the_same_row():
    assert row("A502", 2024, 2, [Decimal("887.10"), None]) == row("A502", 2024, 2, [Decimal("887.1"), None])


def test_summary_ignores_order_and_changes_with_a_sum():
    a = ("A502", 2024, 2, Decimal("1.0"))
    b = ("A503", 2024, 3, Decimal("2.0"))
    assert summary([a, b]) == summary([b, a])
    assert summary([a, b]) != summary([a, ("A503", 2024, 3, Decimal("2.1"))])
