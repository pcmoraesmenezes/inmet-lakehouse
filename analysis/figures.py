"""Figures and sentences of the bronze analysis, each step with a question, a chart and a sentence that answers it."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.patches import Polygon

from core import geo
from core.source_files import CODE_AND_NAME_IN_FILE  # noqa: F401
from core.transform import DAY_HOURS_UTC, NIGHT_HOURS_UTC  # noqa: F401

NOMES = {
    "c02": "Chuva (mm)",
    "c03": "Station pressure (mB)",
    "c04": "Maximum pressure in the hour (mB)",
    "c05": "Minimum pressure in the hour (mB)",
    "c06": "Solar radiation (kJ/m²)",
    "c07": "Air temperature (°C)",
    "c08": "Dew point (°C)",
    "c09": "Maximum temperature in the hour (°C)",
    "c10": "Minimum temperature in the hour (°C)",
    "c11": "Maximum dew point in the hour (°C)",
    "c12": "Minimum dew point in the hour (°C)",
    "c13": "Maximum humidity in the hour (%)",
    "c14": "Minimum humidity in the hour (%)",
    "c15": "Air humidity (%)",
    "c16": "Wind direction (degrees)",
    "c17": "Wind gust (m/s)",
    "c18": "Wind speed (m/s)",
}
MEDIDAS = list(NOMES)
ROTULO_AUSENTE = {**NOMES, "c06": "Daytime solar radiation (kJ/m²)", "c06n": "Night solar radiation (kJ/m²)"}
TETO_COR_AUSENTE = 30
COR = {"neutro": "#8e99a8", "alerta": "#c8372d", "linha": "#2f6f9f", "fundo": "#eef1f5",
       "borda": "#b6bec9", "texto": "#2b2f36", "suave": "#5d6673"}
LIMITE_DESLOCAMENTO_KM = 1
COBERTURA_MINIMA = 0.8
DESVIO_TEMPERATURA_C = 2
GRADIENTE_PADRAO_C_POR_KM = 6.5



def milhar(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def gabarito_ausentes(ausentes: pd.DataFrame) -> dict[int, float]:
    medidas = ausentes[~ausentes.variavel.isin(["c06", "c06n"])]
    por_ano = medidas.groupby("year")[["ausentes", "linhas"]].sum()
    return {int(a): round(float(100 * r.ausentes / r.linhas), 1) for a, r in por_ano.iterrows()}


def ultima_posicao(est: pd.DataFrame) -> pd.DataFrame:
    return est.sort_values("year").groupby("station_code", as_index=False).last()


def deslocamentos(est: pd.DataFrame) -> pd.DataFrame:
    linhas = []
    for station_code, g in est.dropna(subset=["lat", "lon"]).sort_values("year").groupby("station_code"):
        a, b = g.iloc[0], g.iloc[-1]
        linhas.append(dict(station_code=station_code, name=b["name"], ano0=int(a.year), ano1=int(b.year), lat0=a.lat, lon0=a.lon,
                           lat1=b.lat, lon1=b.lon, km=geo.distance_km(a.lat, a.lon, b.lat, b.lon)))
    return pd.DataFrame(linhas)


def _folha(titulo: str, ficha: str, tamanho: tuple[float, float]):
    fig = plt.figure(figsize=tamanho, facecolor="white")
    fig.text(0.03, 0.965, titulo, fontsize=17, weight="bold", color=COR["texto"], va="top")
    fig.text(0.03, 0.915, ficha, fontsize=11, color=COR["suave"], va="top")
    return fig


def _mapa_de_mg(ax, aneis) -> None:
    for anel in aneis:
        ax.add_patch(Polygon(anel, closed=True, facecolor=COR["fundo"], edgecolor=COR["borda"], linewidth=1.2))
    lons, lats = zip(*[p for anel in aneis for p in anel])
    ax.set_xlim(min(lons) - 0.3, max(lons) + 0.3)
    ax.set_ylim(min(lats) - 0.3, max(lats) + 0.3)
    ax.set_aspect(1 / np.cos(np.radians(np.mean([min(lats), max(lats)]))))
    ax.axis("off")


def figura_posicoes(est: pd.DataFrame, caminho: str) -> str:
    aneis = geo.load_outline()
    pos = ultima_posicao(est).dropna(subset=["lat", "lon"])
    pos = pos.assign(em_mg=[geo.dentro(lo, la, aneis) for la, lo in zip(pos.lat, pos.lon)])
    dentro, fora = pos[pos.em_mg], pos[~pos.em_mg]
    anos = f"{int(est.year.min())} a {int(est.year.max())}"
    fig = _folha("Where are the INMET stations in Minas Gerais?",
                 f"{len(pos)} automatic stations, each at the position of its most recent year ({anos})", (10, 8.6))
    ax = fig.add_axes([0.03, 0.04, 0.94, 0.80])
    _mapa_de_mg(ax, aneis)
    ax.scatter(dentro.lon, dentro.lat, s=55, color=COR["linha"], edgecolor="white", linewidth=0.8, zorder=3)
    if len(fora):
        r = fora.iloc[0]
        ax.text(0.0, 0.0, f"Off the map: {r.station_code} {r['name']}, coordinates outside MG (lat {r.lat:.1f}, lon {r.lon:.1f})",
                transform=ax.transAxes, fontsize=11, color=COR["alerta"], va="bottom")
    fig.savefig(caminho, dpi=150, facecolor="white")
    plt.close(fig)
    return f"{len(dentro)} of {len(pos)} stations have coordinates inside MG; {len(fora)} has coordinates outside MG."


def figura_deslocamentos(est: pd.DataFrame, caminho: str) -> str:
    aneis = geo.load_outline()
    desl = deslocamentos(est)
    moveram = desl[desl.km > LIMITE_DESLOCAMENTO_KM].sort_values("km", ascending=False)
    em_mg = pd.Series([geo.dentro(lo, la, aneis) for la, lo in zip(desl.lat1, desl.lon1)], index=desl.index)
    ficaram = desl[(desl.km <= LIMITE_DESLOCAMENTO_KM) & em_mg]
    fig = _folha("Which stations changed place?",
                 f"{len(desl)} stations; arrow from the first to the last year of each, only those that moved more than {LIMITE_DESLOCAMENTO_KM} km",
                 (10, 8.6))
    ax = fig.add_axes([0.03, 0.04, 0.94, 0.80])
    _mapa_de_mg(ax, aneis)
    ax.scatter(ficaram.lon1, ficaram.lat1, s=30, color=COR["neutro"], zorder=2)
    for r in moveram.itertuples():
        ax.annotate("", xy=(r.lon1, r.lat1), xytext=(r.lon0, r.lat0), zorder=4,
                    arrowprops=dict(arrowstyle="-|>", color=COR["alerta"], lw=1.8, shrinkA=0, shrinkB=0))
        ax.text(r.lon1 + 0.12, r.lat1 + 0.08, f"{r.station_code}  {r.km:.0f} km", fontsize=10.5, color=COR["alerta"], zorder=5)
    fig.savefig(caminho, dpi=150, facecolor="white")
    plt.close(fig)
    if moveram.empty:
        return f"None of the {len(desl)} stations moved more than {LIMITE_DESLOCAMENTO_KM} km."
    maior = moveram.iloc[0]
    return (f"{len(moveram)} of {len(desl)} stations moved more than {LIMITE_DESLOCAMENTO_KM} km; "
            f"the largest move was {maior.km:.0f} km ({maior.station_code}).")


def _percentual_por_variavel(ausentes: pd.DataFrame) -> pd.DataFrame:
    tabela = ausentes.assign(pct=100 * ausentes.ausentes / ausentes.linhas)
    return tabela.pivot(index="variavel", columns="year", values="pct")


def figura_ausentes(ausentes: pd.DataFrame, caminho: str) -> str:
    pct = _percentual_por_variavel(ausentes)
    total = ausentes.groupby("variavel")[["ausentes", "linhas"]].sum()
    geral = (100 * total.ausentes / total.linhas).sort_values(ascending=False)
    pct = pct.loc[geral.index]
    horas = int(ausentes.groupby("year").linhas.max().sum())
    anos = list(pct.columns)
    fig = _folha("How much of each measure is missing, year by year?",
                 f"{milhar(horas)} station hours in MG, {anos[0]} to {anos[-1]}; % of hours without a measure (radiation is counted apart, day and night)", (12.5, 9))
    ax = fig.add_axes([0.30, 0.06, 0.66, 0.78])
    teto = TETO_COR_AUSENTE
    ax.imshow(pct.values, cmap="Reds", vmin=0, vmax=teto, aspect="auto")
    ax.set_xticks(range(len(anos)), anos, fontsize=11)
    ax.set_yticks(range(len(pct)), [ROTULO_AUSENTE[v] for v in pct.index], fontsize=11)
    ax.xaxis.tick_top()
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.tick_params(length=0)
    for i in range(pct.shape[0]):
        for j in range(pct.shape[1]):
            v = pct.values[i, j]
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=10.5,
                    color="white" if v > 0.6 * teto else COR["texto"])
    fig.savefig(caminho, dpi=150, facecolor="white")
    plt.close(fig)
    noite = geral["c06n"]
    comuns = geral.drop("c06n")
    mais, menos = comuns.index[0], comuns.index[-1]
    return (f"Radiation has no measure in {noite:.0f}% of the night hours; apart from that, the measure missing most is "
            f"{ROTULO_AUSENTE[mais]} ({comuns[mais]:.0f}% of hours) and the one missing least is {ROTULO_AUSENTE[menos]} ({comuns[menos]:.0f}%).")


def figura_valores_tipicos(faixas: pd.DataFrame, caminho: str) -> str:
    anos = sorted(faixas.year.unique())
    fig = _folha("Did the typical value of each measure change over the years?",
                 f"median of each year and band with 98% of the values, measured hours only; MG, {anos[0]} to {anos[-1]}; "
                 "dashed line: 2019, when the file format changed", (15, 10))
    saltos = []
    for k, station_code in enumerate(MEDIDAS):
        ax = fig.add_axes([0.04 + (k % 4) * 0.24, 0.74 - (k // 4) * 0.175, 0.20, 0.11])
        g = faixas[faixas.variavel == station_code].sort_values("year")
        ax.fill_between(g.year, g.p01, g.p99, color=COR["fundo"], edgecolor="none")
        ax.plot(g.year, g.mediana, color=COR["linha"], linewidth=2, marker="o", markersize=3.5)
        ax.axvline(2018.5, color=COR["borda"], linestyle="--", linewidth=1)
        ax.set_title(NOMES[station_code], fontsize=11, loc="left", color=COR["texto"])
        ax.set_xticks([anos[0], 2019, anos[-1]])
        ax.tick_params(labelsize=9, length=2)
        for lado in ("top", "right"):
            ax.spines[lado].set_visible(False)
        amplitude = float((g.p99 - g.p01).mean())
        saltos.append((float(g.mediana.max() - g.mediana.min()) / amplitude if amplitude else 0.0, station_code, g))
    fig.savefig(caminho, dpi=150, facecolor="white")
    plt.close(fig)
    salto, station_code, g = max(saltos, key=lambda s: s[0])
    menor, maior = g.loc[g.mediana.idxmin()], g.loc[g.mediana.idxmax()]
    return (f"The median of each measure changes at most {salto:.0%} of its value range between years; "
            f"the largest case is {NOMES[station_code]}, from {menor.mediana:.1f} in {int(menor.year)} to {maior.mediana:.1f} in {int(maior.year)}.")


def figura_altitude_temperatura(temp: pd.DataFrame, caminho: str) -> str:
    year = int(temp.year.max())
    base = temp[(temp.year == year) & (temp.cobertura >= COBERTURA_MINIMA)].dropna(subset=["alt", "temp_media"])
    angular, linear = np.polyfit(base.alt, base.temp_media, 1)
    residuo = base.temp_media - (angular * base.alt + linear)
    fora = base[residuo.abs() > DESVIO_TEMPERATURA_C]
    dentro = base.drop(fora.index)
    por_km = -angular * 1000
    fig = _folha("Does temperature fall with altitude as physics expects?",
                 f"{len(base)} stations in {year}; mean temperature of the year against altitude; "
                 f"only stations with at least {COBERTURA_MINIMA:.0%} of the hours measured", (10, 8))
    ax = fig.add_axes([0.10, 0.10, 0.86, 0.74])
    x = np.array([base.alt.min(), base.alt.max()])
    ax.plot(x, angular * x + linear, color=COR["linha"], linewidth=2, label=f"observed: {por_km:.1f} °C per 1000 m")
    ax.plot(x, (angular * x.mean() + linear) - (GRADIENTE_PADRAO_C_POR_KM / 1000) * (x - x.mean()), color=COR["borda"],
            linewidth=2, linestyle="--", label=f"expected: {GRADIENTE_PADRAO_C_POR_KM:.1f} °C per 1000 m")
    ax.scatter(dentro.alt, dentro.temp_media, s=50, color=COR["neutro"], zorder=3)
    ax.scatter(fora.alt, fora.temp_media, s=60, color=COR["alerta"], zorder=4)
    for r in fora.itertuples():
        ax.annotate(r.station_code, (r.alt, r.temp_media), xytext=(6, 5), textcoords="offset points", fontsize=10.5, color=COR["alerta"])
    ax.set_xlabel("Altitude (m)", fontsize=12)
    ax.set_ylabel("Mean temperature of the year (°C)", fontsize=12)
    ax.legend(frameon=False, fontsize=11, loc="upper right")
    for lado in ("top", "right"):
        ax.spines[lado].set_visible(False)
    fig.savefig(caminho, dpi=150, facecolor="white")
    plt.close(fig)
    return (f"Temperature falls {por_km:.1f} °C every 1000 m (the standard atmosphere falls {GRADIENTE_PADRAO_C_POR_KM:.1f}); "
            f"{len(fora)} stations are more than {DESVIO_TEMPERATURA_C} °C away from the trend.")
