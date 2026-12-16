"""Consultas dos mapas do painel, as mesmas no Postgres e no lake."""
from dataclasses import dataclass
from decimal import Decimal

from core.fingerprint import soma_sql
from core.monthly_report import HORAS_DE_SOL_DO_DIA_COMPLETO, KJ_POR_KWH, impressao

# Menos dias que isto deixa a estação comparada em estações do ano diferentes das outras.
DIAS_COMPLETOS_MINIMOS = 330
# O vento é medido dia e noite: com menos horas o dia fica puxado para um dos dois.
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
    # O valor da estação é a soma das medidas dos dias completos dividida por isto.
    divisor: str
    # Abaixo disto a leitura é tratada como defeito de sensor.
    suspeito_abaixo_de: float
    cores: tuple[str, ...]


MAPAS = (
    Mapa("01_sol.png", "Onde bate mais sol no Brasil?", "mais escuro, mais sol", "kWh por m²\npor dia",
         "m.radiation_kj_m2", f"COUNT(CASE WHEN m.radiation_kj_m2 > 0 THEN 1 END) >= {HORAS_DE_SOL_DO_DIA_COMPLETO}",
         f"COUNT(*) * {KJ_POR_KWH}", 3, ("#fbd9ae", "#e8871e", "#a34a06", "#4a1c02")),
    Mapa("02_vento.png", "Onde venta mais no Brasil?", "mais escuro, mais vento", "metros por\nsegundo",
         "m.wind_speed_ms", f"COUNT(m.wind_speed_ms) >= {HORAS_DE_VENTO_DO_DIA_COMPLETO}",
         "SUM(horas)", 0.3, ("#cfe3f5", "#5b9bd5", "#1f5f99", "#08264a")),
)


def sql_por_estacao(mapa: Mapa, motor: str, origem: str, ano: int) -> str:
    """Devolve (cod, nome, uf, regiao, latitude, longitude, soma, divisor, valor) das estações com dias suficientes."""
    estacao = "cod, nome, uf, regiao, latitude, longitude"
    latitude, longitude = COORDENADAS[motor]
    por_dia = (f"SELECT e.cod, e.nome, e.uf, e.regiao, {latitude} AS latitude, {longitude} AS longitude, "
               f"{soma_sql(mapa.coluna, motor)} AS soma, COUNT({mapa.coluna}) AS horas FROM {origem} "
               f"WHERE m.observed_at_utc >= '{ano}-01-01' AND m.observed_at_utc < '{ano + 1}-01-01' "
               f"GROUP BY e.cod, e.nome, e.uf, e.regiao, {latitude}, {longitude}, CAST(m.observed_at_utc AS DATE) "
               f"HAVING {mapa.dia_completo}")
    por_estacao = (f"SELECT {estacao}, SUM(soma) AS soma, {mapa.divisor} AS divisor FROM ({por_dia}) d "
                   f"GROUP BY {estacao} HAVING COUNT(*) >= {DIAS_COMPLETOS_MINIMOS}")
    return f"SELECT {estacao}, soma, divisor, soma / divisor AS valor FROM ({por_estacao}) s"


def resumo_do_mapa(registros: list[tuple]) -> str:
    """Recebe as linhas de sql_por_estacao e devolve 'estações hash', igual nos dois motores.

    Usa a soma e o divisor, que são exatos: o valor já dividido é arredondado de um jeito em cada motor.
    """
    linhas = sorted(f"{r[0]},{Decimal(r[-3]).quantize(Decimal('0.1'))},{int(r[-2])}" for r in registros)
    return f"{len(linhas)} {impressao(chr(10).join(linhas))}"
