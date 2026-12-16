"""Relatório mensal por UF: o mesmo SQL e o mesmo CSV no Postgres e no lake.

As médias saem da soma em decimal exato dividida pela contagem, porque o AVG sobre o real do Postgres e o double do lake
pode diferir na última casa. O sol é a energia por dia, que não muda quando a estação grava a noite como zero ou vazio.
"""
import csv
import hashlib
import io
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal

from core.fingerprint import sum_sql

CABECALHO = ["UF", "Estações com medida", "Horas com vento medido", "Sol (kWh/m² por dia)", "Vento médio (m/s)"]
# Um dia com menos horas de sol que isto está incompleto e puxaria a energia para baixo.
SUN_HOURS_OF_FULL_DAY = 10
KJ_PER_KWH = 3600


def month_sql(motor: str, origem: str, year: int, mes: int) -> str:
    """A origem já aplica as regras de linha da ouro, então estação sem nenhuma medida no mês não entra."""
    inicio, fim = date(year, mes, 1), date(year + mes // 12, mes % 12 + 1, 1)
    completo = f"horas_sol >= {SUN_HOURS_OF_FULL_DAY}"
    por_dia = (f"SELECT e.state, e.station_code, CAST(m.observed_at_utc AS DATE) AS dia, "
               f"COUNT(CASE WHEN m.radiation_kj_m2 > 0 THEN 1 END) AS horas_sol, "
               f"{sum_sql('m.radiation_kj_m2', motor)} AS radiacao, COUNT(m.wind_speed_ms) AS horas_vento, "
               f"{sum_sql('m.wind_speed_ms', motor)} AS vento FROM {origem} "
               f"WHERE m.observed_at_utc >= '{inicio}' AND m.observed_at_utc < '{fim}' "
               f"GROUP BY e.state, e.station_code, CAST(m.observed_at_utc AS DATE)")
    return (f"SELECT state, COUNT(DISTINCT station_code), SUM(horas_vento), SUM(CASE WHEN {completo} THEN radiacao END), "
            f"COUNT(CASE WHEN {completo} THEN 1 END), SUM(vento) FROM ({por_dia}) d GROUP BY state")


def media(soma: Decimal | None, contagem: int, casas: str) -> str:
    if not contagem:
        return ""
    return format((Decimal(soma) / contagem).quantize(Decimal(casas), ROUND_HALF_EVEN), "f")


def build_csv(registros: list[tuple]) -> str:
    """Recebe (uf, estações, horas com vento, kJ/m² dos dias completos, dias completos, soma do vento)."""
    saida = io.StringIO()
    escritor = csv.writer(saida, lineterminator="\n")
    escritor.writerow(CABECALHO)
    for state, estacoes, horas_vento, radiacao, dias, soma_vento in sorted(registros, key=lambda r: r[0]):
        escritor.writerow([state, estacoes, int(horas_vento), media(radiacao, dias * KJ_PER_KWH, "0.01"),
                           media(soma_vento, int(horas_vento), "0.001")])
    return saida.getvalue()


def impressao(texto: str) -> str:
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()
