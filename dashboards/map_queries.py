"""Queries of the dashboard maps, the same on Postgres and on the lake."""
from dataclasses import dataclass
from decimal import Decimal

from core.fingerprint import sum_sql
from core.monthly_report import SUN_HOURS_OF_FULL_DAY, KJ_PER_KWH, impressao

# Fewer days than this leaves the station compared over different seasons than the others.
DIAS_COMPLETOS_MINIMOS = 330
# Wind is measured day and night: with fewer hours the day leans to one of the two.
HORAS_DE_VENTO_DO_DIA_COMPLETO = 18
COORDENADAS = {"postgres": ("e.latitude", "e.longitude"), "lakehouse": ("e.lat", "e.lon")}


@dataclass(frozen=True)
class Mapa:
    arquivo: str
    pergunta: str
    leitura: str
    unidade: str
    coluna: str
    dia_completo: str
    # The value of the station is the sum of the measures of complete days divided by this.
    divisor: str
    # Below this the reading is treated as a sensor defect.
    suspeito_abaixo_de: float
    cores: tuple[str, ...]


MAPAS = (
    Mapa("01_sol.png", "Where does the sun shine most in Brazil?", "darker, more sun", "kWh per m²\nper day",
         "m.radiation_kj_m2", f"COUNT(CASE WHEN m.radiation_kj_m2 > 0 THEN 1 END) >= {SUN_HOURS_OF_FULL_DAY}",
         f"COUNT(*) * {KJ_PER_KWH}", 3, ("#fbd9ae", "#e8871e", "#a34a06", "#4a1c02")),
    Mapa("02_vento.png", "Where is it windiest in Brazil?", "darker, more wind", "metres per\nsecond",
         "m.wind_speed_ms", f"COUNT(m.wind_speed_ms) >= {HORAS_DE_VENTO_DO_DIA_COMPLETO}",
         "SUM(horas)", 0.3, ("#cfe3f5", "#5b9bd5", "#1f5f99", "#08264a")),
)


def sql_por_estacao(mapa: Mapa, motor: str, origem: str, year: int) -> str:
    """Returns (station_code, name, state, region, latitude, longitude, sum, divisor, value) of stations with enough days."""
    estacao = "station_code, name, state, region, latitude, longitude"
    latitude, longitude = COORDENADAS[motor]
    por_dia = (f"SELECT e.station_code, e.name, e.state, e.region, {latitude} AS latitude, {longitude} AS longitude, "
               f"{sum_sql(mapa.coluna, motor)} AS soma, COUNT({mapa.coluna}) AS horas FROM {origem} "
               f"WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{year + 1}-01-01' "
               f"GROUP BY e.station_code, e.name, e.state, e.region, {latitude}, {longitude}, CAST(m.observed_at_utc AS DATE) "
               f"HAVING {mapa.dia_completo}")
    por_estacao = (f"SELECT {estacao}, SUM(soma) AS soma, {mapa.divisor} AS divisor FROM ({por_dia}) d "
                   f"GROUP BY {estacao} HAVING COUNT(*) >= {DIAS_COMPLETOS_MINIMOS}")
    return f"SELECT {estacao}, soma, divisor, soma / divisor AS valor FROM ({por_estacao}) s"


def resumo_do_mapa(registros: list[tuple]) -> str:
    """Takes the rows of sql_por_estacao and returns 'stations hash', equal on both engines.

    Uses the sum and the divisor, which are exact: each engine rounds the divided value its own way.
    """
    linhas = sorted(f"{r[0]},{Decimal(r[-3]).quantize(Decimal('0.1'))},{int(r[-2])}" for r in registros)
    return f"{len(linhas)} {impressao(chr(10).join(linhas))}"
