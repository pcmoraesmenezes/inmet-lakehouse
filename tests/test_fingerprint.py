from decimal import Decimal

from core.fingerprint import row, summary


def test_mesma_soma_em_escalas_diferentes_vira_a_mesma_linha():
    assert row("A502", 2024, 2, [Decimal("887.10"), None]) == row("A502", 2024, 2, [Decimal("887.1"), None])


def test_resumo_nao_depende_da_ordem_e_muda_com_uma_soma():
    a = ("A502", 2024, 2, Decimal("1.0"))
    b = ("A503", 2024, 3, Decimal("2.0"))
    assert summary([a, b]) == summary([b, a])
    assert summary([a, b]) != summary([a, ("A503", 2024, 3, Decimal("2.1"))])
