"""Lists the station-years whose coordinate falls outside the state declared in the file, with the border tolerance.

Usage: python3 -m analysis.stations_outside_state
"""
from collections import defaultdict

from core import geo
from core.source_files import headers_from_zip
from core.transform import decimal

YEARS = range(2016, 2026)


def outside_state() -> dict[tuple[str, str, str], list[tuple[int, float | None]]]:
    outlines = geo.load_outlines()
    outside = defaultdict(list)
    for year in YEARS:
        for _, (_, state, name, station_code, lat, lon, _, _) in headers_from_zip(year):
            lat, lon = decimal(lat), decimal(lon)
            if lat is None or lon is None:
                outside[(state, station_code, name)].append((year, None))
            elif not geo.is_in_state(lon, lat, outlines[state]):
                outside[(state, station_code, name)].append((year, geo.distance_to_border_km(lon, lat, outlines[state])))
    return outside


def main() -> None:
    outside = outside_state()
    for (state, station_code, name), years in sorted(outside.items()):
        distances = [d for _, d in years if d is not None]
        distance = f"{max(distances):.0f} km" if distances else "no coordinates"
        print(f"{state} {station_code} {name}: {len(years)} year(s), up to {distance} from the border")
    print(f"{len(outside)} stations, {sum(len(a) for a in outside.values())} station-years outside their state with a tolerance of {geo.BORDER_TOLERANCE_KM} km")


if __name__ == "__main__":
    main()
