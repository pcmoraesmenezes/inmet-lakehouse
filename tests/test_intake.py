from types import SimpleNamespace

from drills import faults
from core.intake import COLUNAS_DE_MEDIDA, inspecionar, problemas_da_republicacao, problemas_de_unidade

NOME = "INMET_SE_MG_A502_BARBACENA_01-01-2024_A_31-12-2024.CSV"


def arquivo() -> bytes:
    cabecalho = ["REGIAO:;SE", "UF:;MG", "ESTACAO:;BARBACENA", "CODIGO (WMO):;A502", "LATITUDE:;-21,22",
                 "LONGITUDE:;-43,76", "ALTITUDE:;1168,76", "DATA DE FUNDACAO:;05/12/02",
                 ";".join(["Data", "Hora UTC", *COLUNAS_DE_MEDIDA]) + ";"]
    dados = [f"2024/01/01;{h:02d}00 UTC;0;887,7;887,7;887;1;{20 + h / 10};16;20;20;19;16;93;77;79;90;5;2,{h % 10};"
             for h in range(24)]
    return "\r\n".join(cabecalho + dados).encode("latin-1")


def problemas(falha) -> list[str]:
    return inspecionar(falha({NOME: arquivo()}).items())[0]


def test_arquivo_bom_passa_e_entrega_os_dados_da_estacao():
    achados, estacoes = inspecionar({NOME: arquivo()}.items())
    assert achados == []
    assert (estacoes["A502"].alt, estacoes["A502"].linhas) == (1168.76, 24)


def test_falhas_de_arquivo_sao_recusadas():
    for falha in (faults.coluna_nova, faults.data_em_formato_novo, faults.arquivo_cortado, faults.estacao_com_outro_nome):
        assert problemas(falha), falha.__name__


def test_republicacao_acusa_altitude_estacao_ausente_e_linha_perdida():
    publicada = inspecionar({NOME: arquivo()}.items())[1]
    alterada = inspecionar(faults.altitude_alterada({NOME: arquivo()}).items())[1]
    assert "altitude" in problemas_da_republicacao(alterada, publicada)[0]
    assert problemas_da_republicacao({}, publicada) == ["A502: publicada e ausente da entrega"]
    menor = {"A502": SimpleNamespace(**{**vars(publicada["A502"]), "linhas": 23})}
    assert problemas_da_republicacao(menor, publicada) == ["A502: 24 linhas publicadas e 23 na entrega"]


def test_unidade_trocada_sai_da_razao_e_ano_normal_nao():
    assert problemas_de_unidade({"wind_speed_ms": 2.1}, {"wind_speed_ms": 2.0}) == []
    assert problemas_de_unidade({"wind_speed_ms": 7.2}, {"wind_speed_ms": 2.0})
    assert problemas_de_unidade({"wind_speed_ms": None}, {"wind_speed_ms": 2.0})
