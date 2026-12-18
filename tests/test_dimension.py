from datetime import date

import pandas as pd
import pytest

from core import geo
from core.dimension import station_key, build_versions

# 0.0003 degree of latitude is about 33 m; 0.002 degree, about 222 m.
A502 = [(2016, -21.2289, 1155.0), (2017, -21.2286, 1160.0), (2019, -21.2289, 1168.76), (2021, -21.2269, 1168.76)]


def stations(rows):
    return pd.DataFrame([dict(station_code="A502", name="BARBACENA", state="MG", region="SE", lat=lat, lon=-43.7669, alt=alt,
                              founded_on=date(2002, 12, 5), year=year) for year, lat, alt in rows])


def test_new_version_only_when_position_or_altitude_pass_the_limit():
    dimension_table = build_versions(stations(A502))
    assert list(zip(dimension_table.first_year, dimension_table.last_year)) == [(2016, 2019), (2021, 2021)]
    assert list(dimension_table.station_sk) == [15022016, 15022021]
    assert list(dimension_table.is_current) == [False, True]


def test_new_version_at_the_end_keeps_the_old_keys():
    before = build_versions(stations(A502))
    after = build_versions(stations(A502 + [(2026, -21.2269, 1230.0)]))
    assert list(after.station_sk[:2]) == list(before.station_sk)
    assert len(after) == 3


def test_unreadable_altitude_opens_no_version():
    dimension_table = build_versions(stations([(2016, -21.2289, 1155.0), (2017, -21.2289, float("nan"))]))
    assert len(dimension_table) == 1


def test_key_rejects_a_code_outside_the_pattern():
    with pytest.raises(ValueError):
        station_key("A50", 2016)


def test_coordinate_inside_and_outside_the_state():
    mg = geo.load_outlines()["MG"]
    assert geo.is_in_state(-43.7669, -21.2289, mg)
    # S122, labelled MG, sits in Roraima.
    assert not geo.is_in_state(-59.82, 3.36, mg)
