"""Dashboard maps: one dot per INMET station, one question per map.

Usage: PG_DB=inmet_br_tuned python -m analysis.maps 2024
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
from analysis.stations_outside_state import outside_state
from analysis.figures import COLORS, _sheet
from dashboards.map_queries import MAPS, MapSpec, map_fingerprint, sql_por_estacao
from drills.parity import gold_origin
from warehouse.connection import open_connection

OUTPUT = Path(__file__).resolve().parent.parent / "dashboards" / "screenshots"
# Without this limit the oceanic islands of the outline shrink the continent.
MAINLAND_EAST_LONGITUDE = -34.5


def draw(map_spec: MapSpec, stations: pd.DataFrame, suspects: int, year: int) -> None:
    fig = _sheet(map_spec.question,
                 f"{len(stations)} INMET stations in {year}: {map_spec.reading}. "
                 f"Off the map, {suspects} with a suspect reading.", (10, 10))
    ax = fig.add_axes([0.02, 0.02, 0.84, 0.86])
    for rings in geo.load_outlines().values():
        for ring in rings:
            ax.add_patch(Polygon(ring, closed=True, facecolor="white", edgecolor=COLORS["borda"], linewidth=0.8))
    points = ax.scatter(stations.lon, stations.lat, c=stations.value,
                        cmap=LinearSegmentedColormap.from_list(map_spec.source_file, map_spec.palette), s=48,
                        edgecolor=COLORS["text"], linewidth=0.3, zorder=3)
    ax.set_xlim(-74.5, max(MAINLAND_EAST_LONGITUDE, stations.lon.max() + 0.5))
    ax.set_ylim(-34.5, 6)
    ax.set_aspect(1 / np.cos(np.radians(-15)))
    ax.axis("off")
    bar = fig.colorbar(points, cax=fig.add_axes([0.88, 0.25, 0.022, 0.40]))
    bar.ax.set_title(map_spec.unit, fontsize=11, color=COLORS["text"], pad=10)
    bar.outline.set_visible(False)
    fig.savefig(OUTPUT / map_spec.source_file, dpi=130, facecolor="white")
    plt.close(fig)


def main() -> int:
    year = int(sys.argv[1])
    origin = gold_origin([(station_code, a) for (_, station_code, _), years in outside_state().items() for a, _ in years])
    OUTPUT.mkdir(exist_ok=True)
    with open_connection(autocommit=True) as con, con.cursor() as cur:
        for map_spec in MAPS:
            cur.execute(sql_por_estacao(map_spec, "postgres", origin, year))
            records = cur.fetchall()
            print(f"map_spec {map_spec.source_file} {map_fingerprint(records)}")
            column_names = ["station_code", "name", "state", "region", "lat", "lon", "value_sum", "divisor", "value"]
            all_rows = pd.DataFrame(records, columns=column_names).astype({"value": float}).sort_values("station_code")
            stations = all_rows[all_rows.value >= map_spec.suspect_below]
            draw(map_spec, stations, len(all_rows) - len(stations), year)
            print(f"{map_spec.source_file}: {len(stations)} on the map, {len(all_rows) - len(stations)} suspect, "
                  f"minimum {stations.value.min():.2f}, median {stations.value.median():.2f}, "
                  f"maximum {stations.value.max():.2f}")
            print(stations.groupby("region").value.agg(["count", "median"]).sort_values("median", ascending=False).round(2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
