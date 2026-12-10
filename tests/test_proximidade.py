import numpy as np
import pandas as pd
import pytest

from analise.geo import distancia_km
from etl.proximidade import cobertura, distancias_km, juncao, mais_proxima, pontos_por_ano


def test_distancia_e_a_mesma_do_calculo_ponto_a_ponto():
    km = distancias_km(-20.0, -44.0, np.array([-21.0]), np.array([-43.0]))
    assert km[0] == pytest.approx(distancia_km(-20.0, -44.0, -21.0, -43.0))


def test_ponto_usa_a_mediana_das_usinas_vigentes_no_ano():
    geracao = pd.DataFrame({"unidade": ["CJ", "CJ"], "ano": [2020, 2022], "tipo": ["E", "E"], "mwh": [1.0, 1.0]})
    ligados = pd.DataFrame({"unidade": ["CJ"] * 4, "tem_coordenada": [True] * 4,
                            "inicio": pd.to_datetime(["2019-01-01"] * 3 + ["2021-06-01"]), "fim": pd.to_datetime([None] * 4),
                            "lat": [-5.0, -5.1, -12.0, -5.2], "lon": [-36.0, -36.1, -42.0, -36.2]})
    pontos = pontos_por_ano(geracao, ligados)
    assert list(pontos.lat) == pytest.approx([-5.1, -5.15])


def test_estacao_so_vale_no_ano_em_que_tinha_dado():
    pontos = pd.DataFrame({"ano": [2020, 2021, 2020], "lat": [-5.0, -5.0, np.nan], "lon": [-36.0, -36.0, np.nan]})
    estacoes = pd.DataFrame({"cod": ["PERTO", "LONGE"], "ano": [2021, 2020], "lat": [-5.0, -8.0], "lon": [-36.0, -36.0]})
    medida = mais_proxima(pontos, estacoes)
    assert list(medida.estacao[:2]) == ["LONGE", "PERTO"]
    assert pd.isna(medida.estacao[2]) and np.isnan(medida.km[2])


def test_juncao_esvazia_a_estacao_alem_do_limite():
    medidas = pd.DataFrame({"tipo": ["E"] * 3, "unidade": ["a", "b", "c"], "ano": [2020] * 3,
                            "estacao": ["X", "Y", None], "km": [100.0, 100.1, np.nan]})
    tabela = juncao(medidas, 100)
    assert list(tabela.estacao.isna()) == [False, True, True]
    assert tabela.km.isna().sum() == 2


def test_cobertura_pesa_pela_energia_e_conta_quem_nao_tem_estacao_como_fora():
    medidas = pd.DataFrame({"tipo": ["E", "E", "E", "S"], "mwh": [60.0, 30.0, 10.0, 5.0], "km": [5.0, 80.0, np.nan, 500.0]})
    tabela = cobertura(medidas, [10, 100])
    assert list(tabela.loc["E"]) == [60.0, 90.0]
    assert list(tabela.loc["S"]) == [0.0, 0.0]
