"""Lists the station-years whose coordinate falls outside the state declared in the file, with the border tolerance.

Usage: python3 -m analysis.stations_outside_state
"""
from collections import defaultdict

from core import geo
from core.source_files import headers_from_zip
from core.transform import decimal

YEARS = range(2016, 2026)


def fora_da_uf() -> dict[tuple[str, str, str], list[tuple[int, float | None]]]:
    contornos = geo.load_outlines()
    fora = defaultdict(list)
    for year in YEARS:
        for _, (_, state, name, station_code, lat, lon, _, _) in headers_from_zip(year):
            lat, lon = decimal(lat), decimal(lon)
            if lat is None or lon is None:
                fora[(state, station_code, name)].append((year, None))
            elif not geo.is_in_state(lon, lat, contornos[state]):
                fora[(state, station_code, name)].append((year, geo.distance_to_border_km(lon, lat, contornos[state])))
    return fora


def main() -> None:
    fora = fora_da_uf()
    for (state, station_code, name), anos in sorted(fora.items()):
        distancias = [d for _, d in anos if d is not None]
        distancia = f"{max(distancias):.0f} km" if distancias else "no coordinates"
        print(f"{state} {station_code} {name}: {len(anos)} year(s), up to {distancia} from the border")
    print(f"{len(fora)} stations, {sum(len(a) for a in fora.values())} station-years outside their state with a tolerance of {geo.BORDER_TOLERANCE_KM} km")


if __name__ == "__main__":
    main()
