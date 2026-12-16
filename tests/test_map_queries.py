from decimal import Decimal

from dashboards.map_queries import map_fingerprint


def station(station_code: str, value_sum: str, divisor: int, value: str) -> tuple:
    return (station_code, "name", "MG", "SE", -19.0, -44.0, Decimal(value_sum), divisor, Decimal(value))


def test_hash_do_mapa_usa_soma_e_divisor_e_ignora_o_valor_arredondado():
    a = station("A502", "10.0", 3, "3.333333")
    b = station("A503", "5.0", 2, "2.5")
    assert map_fingerprint([a, b]) == map_fingerprint([b, station("A502", "10.00", 3, "3.3333333333")])
    assert map_fingerprint([a, b]) != map_fingerprint([station("A502", "10.1", 3, "3.333333"), b])
