import sqlite3

import pytest

from etl.qualidade import REGRAS, limites
from etl.transformar import COLUNAS_MEDIDA


def passa(regra: str, coluna: str, valor) -> bool:
    return bool(sqlite3.connect(":memory:").execute(f"SELECT {regra} FROM (SELECT ? AS {coluna})", (valor,)).fetchone()[0])


@pytest.mark.parametrize("coluna", COLUNAS_MEDIDA)
def test_faixa_aceita_ausente_e_bordas_e_recusa_fora(coluna):
    regra, (minimo, maximo) = REGRAS[f"faixa_{coluna}"], limites(coluna)
    assert all(passa(regra, coluna, v) for v in (None, minimo, maximo))
    assert not passa(regra, coluna, minimo - 0.1)
    assert not passa(regra, coluna, maximo + 0.1)


@pytest.mark.parametrize("cod", [None, ""])
def test_linha_sem_codigo_de_estacao_e_recusada(cod):
    assert not passa(REGRAS["sem_codigo"], "cod", cod)
