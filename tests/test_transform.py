from datetime import date, datetime
from pathlib import Path

import pytest

from core.source_files import ler_bruto
from core.transform import COLUNAS_MEDIDA, escolher_formato, periodo_do_dia, transformar, valor

DADOS = Path(__file__).resolve().parent / "data"
RADIACAO = 2 + COLUNAS_MEDIDA.index("radiation_kj_m2")
VENTO = 2 + COLUNAS_MEDIDA.index("wind_speed_ms")


def ler(ano: int):
    return transformar(*ler_bruto(DADOS / f"A502_{ano}.csv"))


@pytest.mark.parametrize("ano, radiacao_meia_noite", [(2018, None), (2019, None), (2024, "0")])
def test_tres_versoes_do_arquivo_viram_os_mesmos_tipos(ano, radiacao_meia_noite):
    estacao, medicoes = ler(ano)
    assert estacao[0] == "A502"
    assert estacao[7] == date(2002, 12, 5)
    assert [m[1] for m in medicoes] == [datetime(ano, 1, 1, h) for h in range(3)]
    assert medicoes[0][RADIACAO] == radiacao_meia_noite


def test_ausente_vira_nulo_e_virgula_decimal_vira_ponto():
    _, medicoes = ler(2024)
    assert medicoes[1][RADIACAO] == ".4"
    assert medicoes[0][VENTO] is None
    assert valor("-9999") is None


def test_formato_de_data_desconhecido_e_recusado():
    with pytest.raises(ValueError):
        escolher_formato("01.01.2030", ("%Y-%m-%d", "%d/%m/%y"))


@pytest.mark.parametrize("hora, periodo", [(9, "transicao"), (10, "dia"), (20, "dia"), (21, "transicao"),
                                           (23, "noite"), (0, "noite"), (8, "noite")])
def test_limites_do_periodo_do_dia(hora, periodo):
    assert periodo_do_dia(hora) == periodo
