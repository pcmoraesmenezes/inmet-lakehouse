from decimal import Decimal

from analise.relatorio_mensal import impressao, montar_csv, sql_do_mes


def test_hash_nao_depende_da_ordem_e_muda_com_uma_soma():
    mg = ("MG", 2, 4, Decimal("10.0"), 4, Decimal("6.0"))
    sp = ("SP", 1, 2, Decimal("5.0"), 2, Decimal("3.0"))
    assert impressao(montar_csv([mg, sp])) == impressao(montar_csv([sp, mg]))
    assert impressao(montar_csv([mg, sp])) != impressao(montar_csv([mg, (*sp[:5], Decimal("3.1"))]))


def test_uf_sem_radiacao_no_mes_fica_com_a_media_vazia():
    assert montar_csv([("AC", 1, 4, None, 0, Decimal("0.3"))]).splitlines()[1] == "AC,1,4,,0.075"


def test_dezembro_termina_no_ano_seguinte():
    assert "< '2025-01-01'" in sql_do_mes("postgres", "dw.medicao m", 2024, 12)
