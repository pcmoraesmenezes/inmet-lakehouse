"""Relatório mensal por UF: o mesmo SQL e o mesmo CSV no Postgres e no lake.

A média sai da soma em decimal exato dividida pela contagem, porque o AVG sobre o real do Postgres e o double do lake
pode diferir na última casa.
"""
import csv
import hashlib
import io
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal

from analise.impressao import soma_sql

CABECALHO = ["UF", "Estações com medida", "Horas com vento medido", "Radiação média (kJ/m²)", "Vento médio (m/s)"]


def sql_do_mes(motor: str, origem: str, ano: int, mes: int) -> str:
    """A origem já aplica as regras de linha da ouro, então estação sem nenhuma medida no mês não entra."""
    inicio, fim = date(ano, mes, 1), date(ano + mes // 12, mes % 12 + 1, 1)
    return (f"SELECT e.uf, COUNT(DISTINCT e.cod), COUNT(m.vento_vel_ms), {soma_sql('m.radiacao_kjm2', motor)}, "
            f"COUNT(m.radiacao_kjm2), {soma_sql('m.vento_vel_ms', motor)} FROM {origem} "
            f"WHERE m.data_hora_utc >= '{inicio}' AND m.data_hora_utc < '{fim}' GROUP BY e.uf")


def media(soma: Decimal | None, contagem: int, casas: str) -> str:
    if not contagem:
        return ""
    return format((Decimal(soma) / contagem).quantize(Decimal(casas), ROUND_HALF_EVEN), "f")


def montar_csv(registros: list[tuple]) -> str:
    """Recebe (uf, estações, horas com vento, soma da radiação, horas com radiação, soma do vento)."""
    saida = io.StringIO()
    escritor = csv.writer(saida, lineterminator="\n")
    escritor.writerow(CABECALHO)
    for uf, estacoes, horas_vento, soma_radiacao, horas_radiacao, soma_vento in sorted(registros, key=lambda r: r[0]):
        escritor.writerow([uf, estacoes, horas_vento, media(soma_radiacao, horas_radiacao, "0.01"),
                           media(soma_vento, horas_vento, "0.001")])
    return saida.getvalue()


def impressao(texto: str) -> str:
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()
