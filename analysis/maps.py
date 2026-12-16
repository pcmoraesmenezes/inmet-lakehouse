"""Mapas do painel: um ponto por estação do INMET, uma pergunta por mapa.

Uso: PG_DB=inmet_br_ajustado python -m analysis.maps 2024
"""
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap
from matplotlib.patches import Polygon

from core import geo
from analysis.stations_outside_state import fora_da_uf
from analysis.figures import COR, _folha
from dashboards.map_queries import MAPAS, Mapa, resumo_do_mapa, sql_por_estacao
from drills.parity import origem_da_ouro
from warehouse.connection import abrir

SAIDA = Path(__file__).resolve().parent.parent / "dashboards" / "screenshots"
# Sem este limite as ilhas oceânicas do contorno encolhem o continente.
LONGITUDE_LESTE_DO_CONTINENTE = -34.5


def desenhar(mapa: Mapa, estacoes: pd.DataFrame, suspeitas: int, year: int) -> None:
    fig = _folha(mapa.pergunta,
                 f"{len(estacoes)} estações do INMET em {year}: {mapa.leitura}. "
                 f"Fora do mapa, {suspeitas} com leitura suspeita.", (10, 10))
    ax = fig.add_axes([0.02, 0.02, 0.84, 0.86])
    for aneis in geo.load_outlines().values():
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
    year = int(sys.argv[1])
    origem = origem_da_ouro([(station_code, a) for (_, station_code, _), anos in fora_da_uf().items() for a, _ in anos])
    SAIDA.mkdir(exist_ok=True)
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for mapa in MAPAS:
            cur.execute(sql_por_estacao(mapa, "postgres", origem, year))
            registros = cur.fetchall()
            print(f"mapa {mapa.arquivo} {resumo_do_mapa(registros)}")
            colunas = ["station_code", "name", "state", "region", "lat", "lon", "soma", "divisor", "valor"]
            todas = pd.DataFrame(registros, columns=colunas).astype({"valor": float}).sort_values("station_code")
            estacoes = todas[todas.valor >= mapa.suspeito_abaixo_de]
            desenhar(mapa, estacoes, len(todas) - len(estacoes), year)
            print(f"{mapa.arquivo}: {len(estacoes)} no mapa, {len(todas) - len(estacoes)} suspeitas, "
                  f"mínimo {estacoes.valor.min():.2f}, mediana {estacoes.valor.median():.2f}, "
                  f"máximo {estacoes.valor.max():.2f}")
            print(estacoes.groupby("region").valor.agg(["count", "median"]).sort_values("median", ascending=False).round(2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
