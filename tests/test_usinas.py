import pandas as pd
import pytest

from analise import geo
from etl.usinas import cadastro, espalhamento_km, nucleo, situacao_por_mes, vinculos


def siga(*linhas):
    colunas = ["IdeNucleoCEG", "NomEmpreendimento", "SigUFPrincipal", "NumCoordNEmpreendimento",
               "NumCoordEEmpreendimento", "MdaPotenciaOutorgadaKw"]
    return pd.DataFrame(linhas, columns=colunas)


def relacao(*linhas):
    colunas = ["id_ons_conjunto", "ceg", "dat_iniciorelacionamento", "dat_fimrelacionamento"]
    return pd.DataFrame(linhas, columns=colunas)


CADASTRO = siga(("000008", "E", "MG", "-20,12479858", "-43,87020250", "1400,00"),
                ("000009", "F", "MG", "0,00000000", "0,00000000", "3972,00"),
                ("000010", "G", "MG", "-20,13754468", "-43,89192620", "1440,00"))


def test_nucleo_ignora_o_formato_da_versao():
    assert list(nucleo(pd.Series(["PCH.PH.MG.000008-6.1", "PCH.PH.MG.000008-6.01"]))) == [8, 8]


def test_coordenada_zerada_nao_vale_e_a_valida_cai_no_estado():
    usinas = cadastro(CADASTRO, geo.carregar_contornos()).set_index("nucleo_ceg")
    assert (usinas.tem_coordenada[8], usinas.dentro_da_uf[8]) == (True, True)
    assert usinas.tem_coordenada[9] == False  # noqa: E712
    assert pd.isna(usinas.lat[9])


def meses(*linhas):
    return pd.DataFrame(linhas, columns=["id_ons", "ceg", "conjunto", "mes", "mwh"])


def ligar(geracao, rel):
    return vinculos(geracao, rel).merge(cadastro(CADASTRO, geo.carregar_contornos()), on="nucleo_ceg", how="left")


def test_conjunto_so_conta_quem_estava_vigente_no_mes():
    geracao = meses(("CJ1", None, True, "2020-01-01", 1.0), ("CJ1", None, True, "2022-01-01", 1.0))
    rel = relacao(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None),
                  ("CJ1", "PCH.PH.MG.000009-4.01", "2021-01-01", None))
    assert list(situacao_por_mes(geracao, ligar(geracao, rel)).situacao) == ["ligada", "ligada em parte"]


@pytest.mark.parametrize("linha, esperado", [
    (("X", "PCH.PH.MG.000009-4.01", False, "2020-01-01", 1.0), "sem coordenada"),
    (("X", "PCH.PH.MG.999999-0.01", False, "2020-01-01", 1.0), "sem coordenada"),
    (("PQU_MG", None, False, "2020-01-01", 1.0), "agregado PQU"),
    (("CJ9", None, True, "2020-01-01", 1.0), "sem usina vigente"),
])
def test_situacao_de_quem_nao_liga(linha, esperado):
    geracao = meses(linha, ("CJ1", None, True, "2020-01-01", 1.0))
    rel = relacao(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None))
    assert situacao_por_mes(geracao, ligar(geracao, rel)).situacao[0] == esperado


def test_espalhamento_e_a_maior_distancia_ao_centro():
    geracao = meses(("CJ1", None, True, "2020-01-01", 1.0))
    rel = relacao(("CJ1", "PCH.PH.MG.000008-6.01", "2019-01-01", None),
                  ("CJ1", "PCH.PH.MG.000010-8.01", "2019-01-01", None))
    assert espalhamento_km(ligar(geracao, rel))["CJ1"] == pytest.approx(1.3, abs=0.2)
