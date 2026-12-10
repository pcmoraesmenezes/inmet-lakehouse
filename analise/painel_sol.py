"""Primeiro degrau do painel: onde bate mais sol, um ponto por estação do INMET.

Uso: PG_DB=inmet_br_ajustado python -m analise.painel_sol 2024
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
# Abaixo disto a leitura é tratada como defeito de sensor.
SOL_SUSPEITO_KWH = 3
# Sem este limite as ilhas oceânicas do contorno encolhem o continente.
LONGITUDE_LESTE_DO_CONTINENTE = -34.5
RAMPA_SOL = LinearSegmentedColormap.from_list("sol", ["#fbd9ae", "#e8871e", "#a34a06", "#4a1c02"])


def sql_sol_por_estacao(origem: str, ano: int) -> str:
    por_dia = (f"SELECT m.cod, e.uf, e.regiao, e.latitude, e.longitude, "
               f"{soma_sql('m.radiacao_kjm2', 'postgres')} AS radiacao FROM {origem} "
               f"WHERE m.data_hora_utc >= '{ano}-01-01' AND m.data_hora_utc < '{ano + 1}-01-01' "
               f"GROUP BY m.cod, e.uf, e.regiao, e.latitude, e.longitude, CAST(m.data_hora_utc AS DATE) "
               f"HAVING COUNT(CASE WHEN m.radiacao_kjm2 > 0 THEN 1 END) >= {HORAS_DE_SOL_DO_DIA_COMPLETO}")
    return (f"SELECT cod, uf, regiao, latitude, longitude, SUM(radiacao) / COUNT(*) / {KJ_POR_KWH} FROM ({por_dia}) d "
            f"GROUP BY cod, uf, regiao, latitude, longitude HAVING COUNT(*) >= {DIAS_COMPLETOS_MINIMOS}")


def mapa(estacoes: pd.DataFrame, suspeitas: int, ano: int, caminho: Path) -> None:
    fig = _folha("Onde bate mais sol no Brasil?",
                 f"{len(estacoes)} estações do INMET em {ano}: mais escuro, mais sol. "
                 f"Fora do mapa, {suspeitas} com leitura suspeita.", (10, 10))
    ax = fig.add_axes([0.02, 0.02, 0.84, 0.86])
    for aneis in geo.carregar_contornos().values():
        for anel in aneis:
            ax.add_patch(Polygon(anel, closed=True, facecolor="white", edgecolor=COR["borda"], linewidth=0.8))
    pontos = ax.scatter(estacoes.lon, estacoes.lat, c=estacoes.sol, cmap=RAMPA_SOL, s=48,
                        edgecolor=COR["texto"], linewidth=0.3, zorder=3)
    ax.set_xlim(-74.5, max(LONGITUDE_LESTE_DO_CONTINENTE, estacoes.lon.max() + 0.5))
    ax.set_ylim(-34.5, 6)
    ax.set_aspect(1 / np.cos(np.radians(-15)))
    ax.axis("off")
    barra = fig.colorbar(pontos, cax=fig.add_axes([0.88, 0.25, 0.022, 0.40]))
    barra.ax.set_title("kWh por m²\npor dia", fontsize=11, color=COR["texto"], pad=10)
    barra.outline.set_visible(False)
    fig.savefig(caminho, dpi=130, facecolor="white")
    plt.close(fig)


def main() -> int:
    ano = int(sys.argv[1])
    origem = origem_da_ouro([(cod, a) for (_, cod, _), anos in fora_da_uf().items() for a, _ in anos])
    with abrir(autocommit=True) as con, con.cursor() as cur:
        cur.execute(sql_sol_por_estacao(origem, ano))
        todas = pd.DataFrame(cur.fetchall(), columns=["cod", "uf", "regiao", "lat", "lon", "sol"]).astype({"sol": float})
    estacoes = todas[todas.sol >= SOL_SUSPEITO_KWH]
    SAIDA.mkdir(exist_ok=True)
    mapa(estacoes, len(todas) - len(estacoes), ano, SAIDA / "01_sol.png")
    print(f"{len(estacoes)} no mapa, {len(todas) - len(estacoes)} suspeitas, sem coordenada {estacoes.lat.isna().sum()}")
    print(f"sol mínimo {estacoes.sol.min():.2f}, mediana {estacoes.sol.median():.2f}, máximo {estacoes.sol.max():.2f}")
    print(estacoes.groupby("regiao").sol.agg(["count", "median"]).sort_values("median", ascending=False).round(2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
