from datetime import date, datetime
from pathlib import Path

import pytest

from core.source_files import read_raw
from core.transform import MEASURE_COLUMNS, pick_format, day_period, transformar, value

DATA_DIR = Path(__file__).resolve().parent / "data"
RADIATION = 2 + MEASURE_COLUMNS.index("radiation_kj_m2")
WIND_FIELD = 2 + MEASURE_COLUMNS.index("wind_speed_ms")


def read(year: int):
    return transformar(*read_raw(DATA_DIR / f"A502_{year}.csv"))


@pytest.mark.parametrize("year, midnight_radiation", [(2018, None), (2019, None), (2024, "0")])
def test_three_file_versions_become_the_same_types(year, midnight_radiation):
    station, measurements = read(year)
    assert station[0] == "A502"
    assert station[7] == date(2002, 12, 5)
    assert [m[1] for m in measurements] == [datetime(year, 1, 1, h) for h in range(3)]
    assert measurements[0][RADIATION] == midnight_radiation


def test_missing_becomes_null_and_decimal_comma_becomes_point():
    _, measurements = read(2024)
    assert measurements[1][RADIATION] == ".4"
    assert measurements[0][WIND_FIELD] is None
    assert value("-9999") is None


def test_unknown_date_format_is_rejected():
    with pytest.raises(ValueError):
        pick_format("01.01.2030", ("%Y-%m-%d", "%d/%m/%y"))


@pytest.mark.parametrize("hour, period", [(9, "twilight"), (10, "day"), (20, "day"), (21, "twilight"),
                                           (23, "night"), (0, "night"), (8, "night")])
def test_day_period_limits(hour, period):
    assert day_period(hour) == period
