"""Simulates station A502 gaining a new version and counts how many dimension keys change.

Compares the key by position in the ordering with the key derived from code and first year, on the MG data.
Usage: python3 -m drills.simulate_key
"""
import sys

import pandas as pd

from analysis.expected_gold import stations_in_mg
from core.dimension import build_versions

STATION = "A502"
NEW_YEAR = 2026
SHIFT_DEGREES = 0.02


def with_new_version(stations: pd.DataFrame) -> pd.DataFrame:
    nova = stations[stations.station_code == STATION].sort_values("year").iloc[[-1]].assign(year=NEW_YEAR)
    nova["lat"] = nova["lat"] + SHIFT_DEGREES
    return pd.concat([stations, nova], ignore_index=True)


def changed_keys(before: pd.DataFrame, after: pd.DataFrame, column: str) -> int:
    a = before.set_index(["station_code", "first_year"])[column]
    d = after.set_index(["station_code", "first_year"])[column]
    return int((a != d.reindex(a.index)).sum())


def main() -> None:
    stations = stations_in_mg()
    stations = stations[stations.em_mg]
    before, after = build_versions(stations), build_versions(with_new_version(stations))
    for dim in (before, after):
        dim["posicao"] = range(1, len(dim) + 1)
    print(f"{STATION} with a version in {NEW_YEAR}: dimension from {len(before)} to {len(after)} rows")
    print(f"key by position:  {changed_keys(before, after, 'posicao')} of {len(before)} change")
    swapped = changed_keys(before, after, "station_sk")
    print(f"key by code and year: {swapped} of {len(before)} change, unique keys: {after.station_sk.is_unique}")
    sys.exit(1 if swapped else 0)


if __name__ == "__main__":
    main()
