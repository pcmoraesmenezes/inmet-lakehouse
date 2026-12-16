"""Lista as estações-ano cuja coordenada fica fora da UF declarada no próprio arquivo, com a tolerância de fronteira.

Uso: python3 -m analysis.stations_outside_state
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
        distancia = f"{max(distancias):.0f} km" if distancias else "sem coordenada"
        print(f"{state} {station_code} {name}: {len(anos)} ano(s), até {distancia} da fronteira")
    print(f"{len(fora)} estações, {sum(len(a) for a in fora.values())} estações-year fora da UF com tolerância de {geo.BORDER_TOLERANCE_KM} km")


if __name__ == "__main__":
    main()
