"""Versions the stations: a new version only when position or altitude change by more than rounding."""
import re

import pandas as pd

from core import geo

POSITION_LIMIT_M = 100
ALTITUDE_LIMIT_M = 50
STATION_CODE_PATTERN = re.compile(r"[A-Z]\d{3}")


def station_key(station_code: str, first_year: int) -> int:
    # Derived from code and first year: adding a version to a station does not renumber the others.
    if not STATION_CODE_PATTERN.fullmatch(station_code):
        raise ValueError(f"station code outside the letter and three digits pattern: {station_code!r}")
    return ((ord(station_code[0]) - 64) * 1000 + int(station_code[1:])) * 10000 + first_year


def to_native(value):
    value = value.item() if hasattr(value, "item") else value
    return None if value is None or (isinstance(value, float) and value != value) else value


def has_moved(reference, current) -> bool:
    position_m = 1000 * geo.distance_km(reference.lat, reference.lon, current.lat, current.lon)
    altitude_moved = (pd.notna(reference.alt) and pd.notna(current.alt)
                      and abs(reference.alt - current.alt) > ALTITUDE_LIMIT_M)
    return position_m > POSITION_LIMIT_M or altitude_moved


def build_versions(stations: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for station_code, group_rows in stations.sort_values("year").groupby("station_code"):
        versions: list[dict] = []
        for record in group_rows.itertuples():
            if versions and not has_moved(versions[-1]["reference"], record):
                versions[-1].update(last_year=record.year, record=record)
            else:
                versions.append(dict(first_year=record.year, last_year=record.year, reference=record, record=record))
        latest = group_rows.iloc[-1]
        for i, v in enumerate(versions):
            r = v["record"]
            rows.append(dict(station_code=station_code, name=latest["name"], state=latest.state, region=latest.region, lat=r.lat, lon=r.lon,
                               alt=r.alt, founded_on=latest.founded_on, first_year=int(v["first_year"]),
                               last_year=int(v["last_year"]), is_current=i == len(versions) - 1))
    dimension_table = pd.DataFrame(rows).sort_values(["station_code", "first_year"]).reset_index(drop=True)
    dimension_table.insert(0, "station_sk", [station_key(c, a) for c, a in zip(dimension_table.station_code, dimension_table.first_year)])
    return dimension_table
