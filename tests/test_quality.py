import sqlite3

import pytest

from core.quality import RULES, limits_of
from core.transform import MEASURE_COLUMNS


def passes(rule: str, column: str, value) -> bool:
    return bool(sqlite3.connect(":memory:").execute(f"SELECT {rule} FROM (SELECT ? AS {column})", (value,)).fetchone()[0])


@pytest.mark.parametrize("column", MEASURE_COLUMNS)
def test_range_accepts_missing_and_edges_and_rejects_outside(column):
    rule, (minimum, maximum) = RULES[f"faixa_{column}"], limits_of(column)
    assert all(passes(rule, column, v) for v in (None, minimum, maximum))
    assert not passes(rule, column, minimum - 0.1)
    assert not passes(rule, column, maximum + 0.1)


@pytest.mark.parametrize("station_code", [None, ""])
def test_row_without_station_code_is_rejected(station_code):
    assert not passes(RULES["without_code"], "station_code", station_code)
