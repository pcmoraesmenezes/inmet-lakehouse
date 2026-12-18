import numpy as np
import pandas as pd
import pytest

from core.geo import distance_km
from core.proximity import coverage, distances_km, limit_join, nearest, points_by_year


def test_distance_matches_the_point_by_point_calculation():
    km = distances_km(-20.0, -44.0, np.array([-21.0]), np.array([-43.0]))
    assert km[0] == pytest.approx(distance_km(-20.0, -44.0, -21.0, -43.0))


def test_point_uses_the_median_of_plants_active_in_the_year():
    generation = pd.DataFrame({"unit": ["CJ", "CJ"], "year": [2020, 2022], "plant_type": ["E", "E"], "mwh": [1.0, 1.0]})
    linked = pd.DataFrame({"unit": ["CJ"] * 4, "has_coordinates": [True] * 4,
                            "start": pd.to_datetime(["2019-01-01"] * 3 + ["2021-06-01"]), "end": pd.to_datetime([None] * 4),
                            "lat": [-5.0, -5.1, -12.0, -5.2], "lon": [-36.0, -36.1, -42.0, -36.2]})
    points = points_by_year(generation, linked)
    assert list(points.lat) == pytest.approx([-5.1, -5.15])


def test_station_only_counts_in_a_year_with_data():
    points = pd.DataFrame({"year": [2020, 2021, 2020], "lat": [-5.0, -5.0, np.nan], "lon": [-36.0, -36.0, np.nan]})
    stations = pd.DataFrame({"station_code": ["PERTO", "LONGE"], "year": [2021, 2020], "lat": [-5.0, -8.0], "lon": [-36.0, -36.0]})
    measure = nearest(points, stations)
    assert list(measure.station[:2]) == ["LONGE", "PERTO"]
    assert pd.isna(measure.station[2]) and np.isnan(measure.km[2])


def test_join_empties_the_station_beyond_the_limit():
    measures = pd.DataFrame({"plant_type": ["E"] * 3, "unit": ["a", "b", "c"], "year": [2020] * 3,
                            "station": ["X", "Y", None], "km": [100.0, 100.1, np.nan]})
    table_name = limit_join(measures, 100)
    assert list(table_name.station.isna()) == [False, True, True]
    assert table_name.km.isna().sum() == 2


def test_coverage_weighs_by_energy_and_counts_missing_stations_as_outside():
    measures = pd.DataFrame({"plant_type": ["E", "E", "E", "S"], "mwh": [60.0, 30.0, 10.0, 5.0], "km": [5.0, 80.0, np.nan, 500.0]})
    table_name = coverage(measures, [10, 100])
    assert list(table_name.loc["E"]) == [60.0, 90.0]
    assert list(table_name.loc["S"]) == [0.0, 0.0]
