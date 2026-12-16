from core.contracts import LAYERS, carregar, problemas
from core.transform import MEASURE_COLUMNS

MEDICOES = {"silver": "workspace.silver.measurement", "gold": "workspace.gold.fact_measurement_hourly"}


def test_contratos_bem_formados():
    erros = [erro for camada in LAYERS for tabela, contrato in carregar(camada).items() for erro in problemas(tabela, contrato)]
    assert erros == []


def test_medidas_da_prata_e_da_ouro_sao_as_do_etl_com_a_mesma_unidade():
    unidades = {}
    for camada, tabela in MEDICOES.items():
        colunas = {c["name"]: c for c in carregar(camada)[tabela]["colunas"]}
        assert [n for n in colunas if n in MEASURE_COLUMNS] == MEASURE_COLUMNS
        assert all(colunas[n]["nulo"] and colunas[n].get("unidade") for n in MEASURE_COLUMNS)
        unidades[camada] = {n: colunas[n]["unidade"] for n in MEASURE_COLUMNS}
    assert unidades["silver"] == unidades["gold"]


def test_problemas_acusa_chave_que_aceita_nulo():
    contrato = {"chave": ["station_code"], "colunas": [{"name": "station_code", "tipo": "string", "nulo": True}]}
    assert problemas("t", contrato) == ["t.station_code: is in the key or partition and accepts null"]
