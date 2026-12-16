"""Simulates station A502 gaining a new version and counts how many dimension keys change.

Compares the key by position in the ordering with the key derived from code and first year, on the MG data.
Usage: python3 -m drills.simulate_key
"""
import sys

import pandas as pd

from analysis.expected_gold import estacoes_em_mg
from core.dimension import build_versions

ESTACAO = "A502"
ANO_NOVO = 2026
DESLOCAMENTO_GRAUS = 0.02


def com_versao_nova(estacoes: pd.DataFrame) -> pd.DataFrame:
    nova = estacoes[estacoes.station_code == ESTACAO].sort_values("year").iloc[[-1]].assign(year=ANO_NOVO)
    nova["lat"] = nova["lat"] + DESLOCAMENTO_GRAUS
    return pd.concat([estacoes, nova], ignore_index=True)


def chaves_trocadas(antes: pd.DataFrame, depois: pd.DataFrame, coluna: str) -> int:
    a = antes.set_index(["station_code", "first_year"])[coluna]
    d = depois.set_index(["station_code", "first_year"])[coluna]
    return int((a != d.reindex(a.index)).sum())


def main() -> None:
    estacoes = estacoes_em_mg()
    estacoes = estacoes[estacoes.em_mg]
    antes, depois = build_versions(estacoes), build_versions(com_versao_nova(estacoes))
    for dim in (antes, depois):
        dim["posicao"] = range(1, len(dim) + 1)
    print(f"{ESTACAO} with a version in {ANO_NOVO}: dimension from {len(antes)} to {len(depois)} rows")
    print(f"key by position:  {chaves_trocadas(antes, depois, 'posicao')} of {len(antes)} change")
    trocadas = chaves_trocadas(antes, depois, "station_sk")
    print(f"key by code and year: {trocadas} of {len(antes)} change, unique keys: {depois.station_sk.is_unique}")
    sys.exit(1 if trocadas else 0)


if __name__ == "__main__":
    main()
