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

LABELS = {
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
MEASURES = list(LABELS)
MISSING_LABELS = {**LABELS, "c06": "Daytime solar radiation (kJ/m²)", "c06n": "Night solar radiation (kJ/m²)"}
MISSING_COLOR_CEILING = 30
COLORS = {"neutro": "#8e99a8", "alerta": "#c8372d", "row": "#2f6f9f", "fundo": "#eef1f5",
       "borda": "#b6bec9", "text": "#2b2f36", "suave": "#5d6673"}
MOVE_LIMIT_KM = 1
MIN_COVERAGE = 0.8
TEMPERATURE_DEVIATION_C = 2
STANDARD_LAPSE_C_PER_KM = 6.5



def thousands(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def expected_missing(missing: pd.DataFrame) -> dict[int, float]:
    measures = missing[~missing.variable.isin(["c06", "c06n"])]
    by_year = measures.groupby("year")[["missing", "rows"]].sum()
    return {int(a): round(float(100 * r.missing / r.rows), 1) for a, r in by_year.iterrows()}


def last_position(station_frame: pd.DataFrame) -> pd.DataFrame:
    return station_frame.sort_values("year").groupby("station_code", as_index=False).last()


def displacements(station_frame: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for station_code, g in station_frame.dropna(subset=["lat", "lon"]).sort_values("year").groupby("station_code"):
        a, b = g.iloc[0], g.iloc[-1]
        rows.append(dict(station_code=station_code, name=b["name"], first_year_seen=int(a.year), last_year_seen=int(b.year), lat0=a.lat, lon0=a.lon,
                           lat1=b.lat, lon1=b.lon, km=geo.distance_km(a.lat, a.lon, b.lat, b.lon)))
    return pd.DataFrame(rows)


def _sheet(title: str, profile: str, size_of: tuple[float, float]):
    fig = plt.figure(figsize=size_of, facecolor="white")
    fig.text(0.03, 0.965, title, fontsize=17, weight="bold", color=COLORS["text"], va="top")
    fig.text(0.03, 0.915, profile, fontsize=11, color=COLORS["suave"], va="top")
    return fig


def _mg_map(ax, rings) -> None:
    for ring in rings:
        ax.add_patch(Polygon(ring, closed=True, facecolor=COLORS["fundo"], edgecolor=COLORS["borda"], linewidth=1.2))
    lons, lats = zip(*[p for ring in rings for p in ring])
    ax.set_xlim(min(lons) - 0.3, max(lons) + 0.3)
    ax.set_ylim(min(lats) - 0.3, max(lats) + 0.3)
    ax.set_aspect(1 / np.cos(np.radians(np.mean([min(lats), max(lats)]))))
    ax.axis("off")


def figure_positions(station_frame: pd.DataFrame, path: str) -> str:
    rings = geo.load_outline()
    pos = last_position(station_frame).dropna(subset=["lat", "lon"])
    pos = pos.assign(em_mg=[geo.inside(lo, la, rings) for la, lo in zip(pos.lat, pos.lon)])
    inside, outside = pos[pos.em_mg], pos[~pos.em_mg]
    years = f"{int(station_frame.year.min())} a {int(station_frame.year.max())}"
    fig = _sheet("Where are the INMET stations in Minas Gerais?",
                 f"{len(pos)} automatic stations, each at the position of its most recent year ({years})", (10, 8.6))
    ax = fig.add_axes([0.03, 0.04, 0.94, 0.80])
    _mg_map(ax, rings)
    ax.scatter(inside.lon, inside.lat, s=55, color=COLORS["row"], edgecolor="white", linewidth=0.8, zorder=3)
    if len(outside):
        r = outside.iloc[0]
        ax.text(0.0, 0.0, f"Off the map: {r.station_code} {r['name']}, coordinates outside MG (lat {r.lat:.1f}, lon {r.lon:.1f})",
                transform=ax.transAxes, fontsize=11, color=COLORS["alerta"], va="bottom")
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)
    return f"{len(inside)} of {len(pos)} stations have coordinates inside MG; {len(outside)} has coordinates outside MG."


def figure_displacements(station_frame: pd.DataFrame, path: str) -> str:
    rings = geo.load_outline()
    moves = displacements(station_frame)
    moved = moves[moves.km > MOVE_LIMIT_KM].sort_values("km", ascending=False)
    em_mg = pd.Series([geo.inside(lo, la, rings) for la, lo in zip(moves.lat1, moves.lon1)], index=moves.index)
    remaining = moves[(moves.km <= MOVE_LIMIT_KM) & em_mg]
    fig = _sheet("Which stations changed place?",
                 f"{len(moves)} stations; arrow from the first to the last year of each, only those that moved more than {MOVE_LIMIT_KM} km",
                 (10, 8.6))
    ax = fig.add_axes([0.03, 0.04, 0.94, 0.80])
    _mg_map(ax, rings)
    ax.scatter(remaining.lon1, remaining.lat1, s=30, color=COLORS["neutro"], zorder=2)
    for r in moved.itertuples():
        ax.annotate("", xy=(r.lon1, r.lat1), xytext=(r.lon0, r.lat0), zorder=4,
                    arrowprops=dict(arrowstyle="-|>", color=COLORS["alerta"], lw=1.8, shrinkA=0, shrinkB=0))
        ax.text(r.lon1 + 0.12, r.lat1 + 0.08, f"{r.station_code}  {r.km:.0f} km", fontsize=10.5, color=COLORS["alerta"], zorder=5)
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)
    if moved.empty:
        return f"None of the {len(moves)} stations moved more than {MOVE_LIMIT_KM} km."
    largest = moved.iloc[0]
    return (f"{len(moved)} of {len(moves)} stations moved more than {MOVE_LIMIT_KM} km; "
            f"the largest move was {largest.km:.0f} km ({largest.station_code}).")


def _share_by_variable(missing: pd.DataFrame) -> pd.DataFrame:
    table_name = missing.assign(pct=100 * missing.missing / missing.rows)
    return table_name.pivot(index="variable", columns="year", values="pct")


def figure_missing(missing: pd.DataFrame, path: str) -> str:
    pct = _share_by_variable(missing)
    total = missing.groupby("variable")[["missing", "rows"]].sum()
    overall = (100 * total.missing / total.rows).sort_values(ascending=False)
    pct = pct.loc[overall.index]
    hours = int(missing.groupby("year").rows.max().sum())
    years = list(pct.columns)
    fig = _sheet("How much of each measure is missing, year by year?",
                 f"{thousands(hours)} station hours in MG, {years[0]} to {years[-1]}; % of hours without a measure (radiation is counted apart, day and night)", (12.5, 9))
    ax = fig.add_axes([0.30, 0.06, 0.66, 0.78])
    ceiling = MISSING_COLOR_CEILING
    ax.imshow(pct.values, cmap="Reds", vmin=0, vmax=ceiling, aspect="auto")
    ax.set_xticks(range(len(years)), years, fontsize=11)
    ax.set_yticks(range(len(pct)), [MISSING_LABELS[v] for v in pct.index], fontsize=11)
    ax.xaxis.tick_top()
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.tick_params(length=0)
    for i in range(pct.shape[0]):
        for j in range(pct.shape[1]):
            v = pct.values[i, j]
            ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=10.5,
                    color="white" if v > 0.6 * ceiling else COLORS["text"])
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)
    night = overall["c06n"]
    common = overall.drop("c06n")
    most, least = common.index[0], common.index[-1]
    return (f"Radiation has no measure in {night:.0f}% of the night hours; apart from that, the measure missing most is "
            f"{MISSING_LABELS[most]} ({common[most]:.0f}% of hours) and the one missing least is {MISSING_LABELS[least]} ({common[least]:.0f}%).")


def figure_typical_values(bands: pd.DataFrame, path: str) -> str:
    years = sorted(bands.year.unique())
    fig = _sheet("Did the typical value of each measure change over the years?",
                 f"median of each year and band with 98% of the values, measured hours only; MG, {years[0]} to {years[-1]}; "
                 "dashed line: 2019, when the file format changed", (15, 10))
    jumps = []
    for k, station_code in enumerate(MEASURES):
        ax = fig.add_axes([0.04 + (k % 4) * 0.24, 0.74 - (k // 4) * 0.175, 0.20, 0.11])
        g = bands[bands.variable == station_code].sort_values("year")
        ax.fill_between(g.year, g.p01, g.p99, color=COLORS["fundo"], edgecolor="none")
        ax.plot(g.year, g.median_value, color=COLORS["row"], linewidth=2, marker="o", markersize=3.5)
        ax.axvline(2018.5, color=COLORS["borda"], linestyle="--", linewidth=1)
        ax.set_title(LABELS[station_code], fontsize=11, loc="left", color=COLORS["text"])
        ax.set_xticks([years[0], 2019, years[-1]])
        ax.tick_params(labelsize=9, length=2)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        span = float((g.p99 - g.p01).mean())
        jumps.append((float(g.median_value.max() - g.median_value.min()) / span if span else 0.0, station_code, g))
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)
    jump, station_code, g = max(jumps, key=lambda s: s[0])
    smallest, largest = g.loc[g.median_value.idxmin()], g.loc[g.median_value.idxmax()]
    return (f"The median of each measure changes at most {jump:.0%} of its value range between years; "
            f"the largest case is {LABELS[station_code]}, from {smallest.median_value:.1f} in {int(smallest.year)} to {largest.median_value:.1f} in {int(largest.year)}.")


def figure_altitude_temperature(temp: pd.DataFrame, path: str) -> str:
    year = int(temp.year.max())
    base = temp[(temp.year == year) & (temp.coverage >= MIN_COVERAGE)].dropna(subset=["alt", "mean_temperature"])
    angular, linear = np.polyfit(base.alt, base.mean_temperature, 1)
    residue = base.mean_temperature - (angular * base.alt + linear)
    outside = base[residue.abs() > TEMPERATURE_DEVIATION_C]
    inside = base.drop(outside.index)
    per_km = -angular * 1000
    fig = _sheet("Does temperature fall with altitude as physics expects?",
                 f"{len(base)} stations in {year}; mean temperature of the year against altitude; "
                 f"only stations with at least {MIN_COVERAGE:.0%} of the hours measured", (10, 8))
    ax = fig.add_axes([0.10, 0.10, 0.86, 0.74])
    x = np.array([base.alt.min(), base.alt.max()])
    ax.plot(x, angular * x + linear, color=COLORS["row"], linewidth=2, label=f"observed: {per_km:.1f} °C per 1000 m")
    ax.plot(x, (angular * x.mean() + linear) - (STANDARD_LAPSE_C_PER_KM / 1000) * (x - x.mean()), color=COLORS["borda"],
            linewidth=2, linestyle="--", label=f"expected: {STANDARD_LAPSE_C_PER_KM:.1f} °C per 1000 m")
    ax.scatter(inside.alt, inside.mean_temperature, s=50, color=COLORS["neutro"], zorder=3)
    ax.scatter(outside.alt, outside.mean_temperature, s=60, color=COLORS["alerta"], zorder=4)
    for r in outside.itertuples():
        ax.annotate(r.station_code, (r.alt, r.mean_temperature), xytext=(6, 5), textcoords="offset points", fontsize=10.5, color=COLORS["alerta"])
    ax.set_xlabel("Altitude (m)", fontsize=12)
    ax.set_ylabel("Mean temperature of the year (°C)", fontsize=12)
    ax.legend(frameon=False, fontsize=11, loc="upper right")
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    fig.savefig(path, dpi=150, facecolor="white")
    plt.close(fig)
    return (f"Temperature falls {per_km:.1f} °C every 1000 m (the standard atmosphere falls {STANDARD_LAPSE_C_PER_KM:.1f}); "
            f"{len(outside)} stations are more than {TEMPERATURE_DEVIATION_C} °C away from the trend.")
