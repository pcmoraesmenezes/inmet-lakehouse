from decimal import Decimal

from dashboards.map_queries import resumo_do_mapa


def estacao(station_code: str, soma: str, divisor: int, valor: str) -> tuple:
    return (station_code, "name", "MG", "SE", -19.0, -44.0, Decimal(soma), divisor, Decimal(valor))


def test_hash_do_mapa_usa_soma_e_divisor_e_ignora_o_valor_arredondado():
    a = estacao("A502", "10.0", 3, "3.333333")
    b = estacao("A503", "5.0", 2, "2.5")
    assert resumo_do_mapa([a, b]) == resumo_do_mapa([b, estacao("A502", "10.00", 3, "3.3333333333")])
    assert resumo_do_mapa([a, b]) != resumo_do_mapa([estacao("A502", "10.1", 3, "3.333333"), b])
