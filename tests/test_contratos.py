from analise.contratos import CAMADAS, carregar, problemas
from etl.transformar import COLUNAS_MEDIDA

MEDICOES = {"prata": "workspace.inmet.silver_medicao", "ouro": "workspace.inmet.gold_fato_medicao_hora"}


def test_contratos_bem_formados():
    erros = [erro for camada in CAMADAS for tabela, contrato in carregar(camada).items() for erro in problemas(tabela, contrato)]
    assert erros == []


def test_medidas_da_prata_e_da_ouro_sao_as_do_etl_com_a_mesma_unidade():
    unidades = {}
    for camada, tabela in MEDICOES.items():
        colunas = {c["nome"]: c for c in carregar(camada)[tabela]["colunas"]}
        assert [n for n in colunas if n in COLUNAS_MEDIDA] == COLUNAS_MEDIDA
        assert all(colunas[n]["nulo"] and colunas[n].get("unidade") for n in COLUNAS_MEDIDA)
        unidades[camada] = {n: colunas[n]["unidade"] for n in COLUNAS_MEDIDA}
    assert unidades["prata"] == unidades["ouro"]


def test_problemas_acusa_chave_que_aceita_nulo():
    contrato = {"chave": ["cod"], "colunas": [{"nome": "cod", "tipo": "string", "nulo": True}]}
    assert problemas("t", contrato) == ["t.cod: está na chave ou na partição e aceita nulo"]
