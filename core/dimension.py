"""Versiona as estacoes: uma versao nova so quando a posicao ou a altitude mudam alem do arredondamento."""
import re

import pandas as pd

from core import geo

LIMITE_POSICAO_M = 100
LIMITE_ALTITUDE_M = 50
CODIGO_DA_ESTACAO = re.compile(r"[A-Z]\d{3}")


def chave_estacao(cod: str, first_year: int) -> int:
    # Derivada de cod e first_year: acrescentar uma versão a uma estação não renumera as demais.
    if not CODIGO_DA_ESTACAO.fullmatch(cod):
        raise ValueError(f"codigo de estacao fora do padrao letra e tres digitos: {cod!r}")
    return ((ord(cod[0]) - 64) * 1000 + int(cod[1:])) * 10000 + first_year


def nativo(valor):
    valor = valor.item() if hasattr(valor, "item") else valor
    return None if valor is None or (isinstance(valor, float) and valor != valor) else valor


def mudou(referencia, atual) -> bool:
    posicao_m = 1000 * geo.distancia_km(referencia.lat, referencia.lon, atual.lat, atual.lon)
    altitude_mudou = (pd.notna(referencia.alt) and pd.notna(atual.alt)
                      and abs(referencia.alt - atual.alt) > LIMITE_ALTITUDE_M)
    return posicao_m > LIMITE_POSICAO_M or altitude_mudou


def versionar(estacoes: pd.DataFrame) -> pd.DataFrame:
    linhas = []
    for cod, grupo in estacoes.sort_values("ano").groupby("cod"):
        versoes: list[dict] = []
        for registro in grupo.itertuples():
            if versoes and not mudou(versoes[-1]["referencia"], registro):
                versoes[-1].update(last_year=registro.ano, registro=registro)
            else:
                versoes.append(dict(first_year=registro.ano, last_year=registro.ano, referencia=registro, registro=registro))
        ultimo = grupo.iloc[-1]
        for i, v in enumerate(versoes):
            r = v["registro"]
            linhas.append(dict(cod=cod, nome=ultimo.nome, uf=ultimo.uf, regiao=ultimo.regiao, lat=r.lat, lon=r.lon,
                               alt=r.alt, founded_on=ultimo.founded_on, first_year=int(v["first_year"]),
                               last_year=int(v["last_year"]), atual=i == len(versoes) - 1))
    dimensao = pd.DataFrame(linhas).sort_values(["cod", "first_year"]).reset_index(drop=True)
    dimensao.insert(0, "station_sk", [chave_estacao(c, a) for c, a in zip(dimensao.cod, dimensao.first_year)])
    return dimensao
