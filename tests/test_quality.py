import sqlite3

import pytest

from core.quality import RULES, limites
from core.transform import MEASURE_COLUMNS


def passa(regra: str, coluna: str, valor) -> bool:
    return bool(sqlite3.connect(":memory:").execute(f"SELECT {regra} FROM (SELECT ? AS {coluna})", (valor,)).fetchone()[0])


@pytest.mark.parametrize("coluna", MEASURE_COLUMNS)
def test_faixa_aceita_ausente_e_bordas_e_recusa_fora(coluna):
    regra, (minimo, maximo) = RULES[f"faixa_{coluna}"], limites(coluna)
    assert all(passa(regra, coluna, v) for v in (None, minimo, maximo))
    assert not passa(regra, coluna, minimo - 0.1)
    assert not passa(regra, coluna, maximo + 0.1)


@pytest.mark.parametrize("station_code", [None, ""])
def test_linha_sem_codigo_de_estacao_e_recusada(station_code):
    assert not passa(RULES["sem_codigo"], "station_code", station_code)
