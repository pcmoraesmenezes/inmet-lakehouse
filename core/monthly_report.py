"""Monthly report per state: the same SQL and the same CSV on Postgres and on the lake.

Means come from the exact decimal sum divided by the count, because AVG over the Postgres real and the lake double
may differ in the last place. Sun is energy per day, which does not change when a station records night as zero or empty.
"""
import csv
import hashlib
import io
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal

from core.fingerprint import sum_sql

CABECALHO = ["State", "Stations with measures", "Hours with measured wind", "Sun (kWh/m² per day)", "Mean wind (m/s)"]
# A day with fewer sun hours than this is incomplete and would pull the energy down.
SUN_HOURS_OF_FULL_DAY = 10
KJ_PER_KWH = 3600


def month_sql(motor: str, origem: str, year: int, mes: int) -> str:
    """The source already applies the gold row rules, so a station with no measure in the month is left out."""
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
    """Takes (state, stations, hours with wind, kJ/m² of complete days, complete days, wind sum)."""
    saida = io.StringIO()
    escritor = csv.writer(saida, lineterminator="\n")
    escritor.writerow(CABECALHO)
    for state, estacoes, horas_vento, radiacao, dias, soma_vento in sorted(registros, key=lambda r: r[0]):
        escritor.writerow([state, estacoes, int(horas_vento), media(radiacao, dias * KJ_PER_KWH, "0.01"),
                           media(soma_vento, int(horas_vento), "0.001")])
    return saida.getvalue()


def impressao(texto: str) -> str:
    return hashlib.sha256(texto.encode("utf-8")).hexdigest()
