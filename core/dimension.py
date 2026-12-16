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


def nativo(valor):
    valor = valor.item() if hasattr(valor, "item") else valor
    return None if valor is None or (isinstance(valor, float) and valor != valor) else valor


def has_moved(referencia, atual) -> bool:
    posicao_m = 1000 * geo.distance_km(referencia.lat, referencia.lon, atual.lat, atual.lon)
    altitude_mudou = (pd.notna(referencia.alt) and pd.notna(atual.alt)
                      and abs(referencia.alt - atual.alt) > ALTITUDE_LIMIT_M)
    return posicao_m > POSITION_LIMIT_M or altitude_mudou


def build_versions(estacoes: pd.DataFrame) -> pd.DataFrame:
    linhas = []
    for station_code, grupo in estacoes.sort_values("year").groupby("station_code"):
        versoes: list[dict] = []
        for registro in grupo.itertuples():
            if versoes and not has_moved(versoes[-1]["referencia"], registro):
                versoes[-1].update(last_year=registro.year, registro=registro)
            else:
                versoes.append(dict(first_year=registro.year, last_year=registro.year, referencia=registro, registro=registro))
        ultimo = grupo.iloc[-1]
        for i, v in enumerate(versoes):
            r = v["registro"]
            linhas.append(dict(station_code=station_code, name=ultimo["name"], state=ultimo.state, region=ultimo.region, lat=r.lat, lon=r.lon,
                               alt=r.alt, founded_on=ultimo.founded_on, first_year=int(v["first_year"]),
                               last_year=int(v["last_year"]), atual=i == len(versoes) - 1))
    dimensao = pd.DataFrame(linhas).sort_values(["station_code", "first_year"]).reset_index(drop=True)
    dimensao.insert(0, "station_sk", [station_key(c, a) for c, a in zip(dimensao.station_code, dimensao.first_year)])
    return dimensao
