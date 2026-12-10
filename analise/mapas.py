"""Mapas do painel: um ponto por estação do INMET, uma pergunta por mapa.

Uso: PG_DB=inmet_br_ajustado python -m analise.mapas 2024
"""
import sys
from dataclasses import dataclass
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.patches import Polygon

from analise import geo
from analise.estacoes_fora_da_uf import fora_da_uf
from analise.figuras import COR, _folha
from analise.impressao import soma_sql
from analise.paridade import origem_da_ouro
from analise.relatorio_mensal import HORAS_DE_SOL_DO_DIA_COMPLETO, KJ_POR_KWH
from etl.conexao import abrir

SAIDA = Path(__file__).resolve().parent / "painel"
# Menos dias que isto deixa a estação comparada em estações do ano diferentes das outras.
DIAS_COMPLETOS_MINIMOS = 330
# O vento é medido dia e noite: com menos horas o dia fica puxado para um dos dois.
HORAS_DE_VENTO_DO_DIA_COMPLETO = 18
# Sem este limite as ilhas oceânicas do contorno encolhem o continente.
LONGITUDE_LESTE_DO_CONTINENTE = -34.5


@dataclass(frozen=True)
class Mapa:
    arquivo: str
    pergunta: str
    leitura: str
    unidade: str
    coluna: str
    dia_completo: str
    valor: str
    # Abaixo disto a leitura é tratada como defeito de sensor.
    suspeito_abaixo_de: float
    cores: tuple[str, ...]


MAPAS = (
    Mapa("01_sol.png", "Onde bate mais sol no Brasil?", "mais escuro, mais sol", "kWh por m²\npor dia",
         "m.radiacao_kjm2", f"COUNT(CASE WHEN m.radiacao_kjm2 > 0 THEN 1 END) >= {HORAS_DE_SOL_DO_DIA_COMPLETO}",
         f"SUM(soma) / COUNT(*) / {KJ_POR_KWH}", 3, ("#fbd9ae", "#e8871e", "#a34a06", "#4a1c02")),
    Mapa("02_vento.png", "Onde venta mais no Brasil?", "mais escuro, mais vento", "metros por\nsegundo",
         "m.vento_vel_ms", f"COUNT(m.vento_vel_ms) >= {HORAS_DE_VENTO_DO_DIA_COMPLETO}",
         "SUM(soma) / SUM(horas)", 0.3, ("#cfe3f5", "#5b9bd5", "#1f5f99", "#08264a")),
)


def sql_por_estacao(mapa: Mapa, origem: str, ano: int) -> str:
    estacao = "cod, uf, regiao, latitude, longitude"
    por_dia = (f"SELECT m.cod, e.uf, e.regiao, e.latitude, e.longitude, "
               f"{soma_sql(mapa.coluna, 'postgres')} AS soma, COUNT({mapa.coluna}) AS horas FROM {origem} "
               f"WHERE m.data_hora_utc >= '{ano}-01-01' AND m.data_hora_utc < '{ano + 1}-01-01' "
               f"GROUP BY m.cod, e.uf, e.regiao, e.latitude, e.longitude, CAST(m.data_hora_utc AS DATE) "
               f"HAVING {mapa.dia_completo}")
    return (f"SELECT {estacao}, {mapa.valor} FROM ({por_dia}) d "
            f"GROUP BY {estacao} HAVING COUNT(*) >= {DIAS_COMPLETOS_MINIMOS}")


def desenhar(mapa: Mapa, estacoes: pd.DataFrame, suspeitas: int, ano: int) -> None:
    fig = _folha(mapa.pergunta,
                 f"{len(estacoes)} estações do INMET em {ano}: {mapa.leitura}. "
                 f"Fora do mapa, {suspeitas} com leitura suspeita.", (10, 10))
    ax = fig.add_axes([0.02, 0.02, 0.84, 0.86])
    for aneis in geo.carregar_contornos().values():
        for anel in aneis:
            ax.add_patch(Polygon(anel, closed=True, facecolor="white", edgecolor=COR["borda"], linewidth=0.8))
    pontos = ax.scatter(estacoes.lon, estacoes.lat, c=estacoes.valor,
                        cmap=LinearSegmentedColormap.from_list(mapa.arquivo, mapa.cores), s=48,
                        edgecolor=COR["texto"], linewidth=0.3, zorder=3)
    ax.set_xlim(-74.5, max(LONGITUDE_LESTE_DO_CONTINENTE, estacoes.lon.max() + 0.5))
    ax.set_ylim(-34.5, 6)
    ax.set_aspect(1 / np.cos(np.radians(-15)))
    ax.axis("off")
    barra = fig.colorbar(pontos, cax=fig.add_axes([0.88, 0.25, 0.022, 0.40]))
    barra.ax.set_title(mapa.unidade, fontsize=11, color=COR["texto"], pad=10)
    barra.outline.set_visible(False)
    fig.savefig(SAIDA / mapa.arquivo, dpi=130, facecolor="white")
    plt.close(fig)


def main() -> int:
    ano = int(sys.argv[1])
    origem = origem_da_ouro([(cod, a) for (_, cod, _), anos in fora_da_uf().items() for a, _ in anos])
    SAIDA.mkdir(exist_ok=True)
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for mapa in MAPAS:
            cur.execute(sql_por_estacao(mapa, origem, ano))
            colunas = ["cod", "uf", "regiao", "lat", "lon", "valor"]
            todas = pd.DataFrame(cur.fetchall(), columns=colunas).astype({"valor": float})
            estacoes = todas[todas.valor >= mapa.suspeito_abaixo_de]
            desenhar(mapa, estacoes, len(todas) - len(estacoes), ano)
            print(f"{mapa.arquivo}: {len(estacoes)} no mapa, {len(todas) - len(estacoes)} suspeitas, "
                  f"mínimo {estacoes.valor.min():.2f}, mediana {estacoes.valor.median():.2f}, "
                  f"máximo {estacoes.valor.max():.2f}")
            print(estacoes.groupby("regiao").valor.agg(["count", "median"]).sort_values("median", ascending=False).round(2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
