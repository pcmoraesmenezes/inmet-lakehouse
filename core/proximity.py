"""Distance between where energy is generated and the nearest station that had data in the same year."""
import numpy as np
import pandas as pd

from core.geo import EARTH_RADIUS_KM


def distances_km(lat: float, lon: float, lats: np.ndarray, lons: np.ndarray) -> np.ndarray:
    p1, p2 = np.radians(lat), np.radians(lats)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lons - lon) / 2) ** 2
    return 2 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(a))


def points_by_year(generation: pd.DataFrame, linked: pd.DataFrame) -> pd.DataFrame:
    """Adds to each unit and year the median coordinate of the plants active in that year."""
    with_location = linked.loc[linked.has_coordinates.eq(True), ["unit", "start", "end", "lat", "lon"]]
    pairs = generation[["unit", "year"]].drop_duplicates().merge(with_location, on="unit")
    year_start = pd.to_datetime(pairs.year.astype(str) + "-01-01")
    year_end = pd.to_datetime(pairs.year.astype(str) + "-12-31")
    active = (pairs.start.isna() | (pairs.start <= year_end)) & (pairs.end.isna() | (pairs.end >= year_start))
    # Median: one wrong coordinate in the registry would drag the mean by hundreds of kilometres.
    points = pairs[active].groupby(["unit", "year"])[["lat", "lon"]].median().reset_index()
    return generation.merge(points, on=["unit", "year"], how="left")


def nearest(points: pd.DataFrame, stations: pd.DataFrame) -> pd.DataFrame:
    """For each point, the nearest station of the same year and the distance; empty when there is none."""
    by_year = {year: (g.station_code.to_numpy(), g.lat.to_numpy(float), g.lon.to_numpy(float)) for year, g in stations.groupby("year")}
    found = []
    for p in points.itertuples():
        if pd.isna(p.lat) or p.year not in by_year:
            found.append((None, float("nan")))
            continue
        station_codes, lats, lons = by_year[p.year]
        km = distances_km(p.lat, p.lon, lats, lons)
        i = int(np.argmin(km))
        found.append((station_codes[i], float(km[i])))
    return points.assign(station=[c for c, _ in found], km=[k for _, k in found])


def limit_join(measures: pd.DataFrame, limit_km: float) -> pd.DataFrame:
    """One row per unit and year, with station and distance only when it is within the limit."""
    outside = ~(measures.km <= limit_km)
    table_name = measures[["plant_type", "unit", "year", "station", "km"]].copy()
    table_name.loc[outside, "station"] = None
    table_name.loc[outside, "km"] = float("nan")
    return table_name


def coverage(measures: pd.DataFrame, limits_of: list[int]) -> pd.DataFrame:
    """Share of the energy of each type with a station within each limit."""
    total = measures.groupby("plant_type").mwh.sum()
    return pd.DataFrame({f"{limit} km": 100 * measures[measures.km <= limit].groupby("plant_type").mwh.sum().reindex(total.index, fill_value=0) / total
                         for limit in limits_of}).round(1)
