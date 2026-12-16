"""Builds core/data/state_outlines.geojson: the outer outline of the 27 states, simplified to 0.01 degree.

Source: Natural Earth 1:10m admin-1 (public domain), file ne_10m_admin_1_states_provinces.geojson.
Usage: python3 -m analysis.build_outlines PATH_TO_THE_NATURAL_EARTH_FILE
"""
import json
import math
import sys
from pathlib import Path

from core.geo import distance_to_segment

OUTPUT = Path(__file__).resolve().parent.parent / "core" / "data" / "state_outlines.geojson"
TOLERANCE_DEGREES = 0.01


def douglas_peucker(points: list[list[float]], tolerance: float) -> list[list[float]]:
    manter = [False] * len(points)
    manter[0] = manter[-1] = True
    stacked = [(0, len(points) - 1)]
    while stacked:
        start_text, end = stacked.pop()
        far, index_size = 0.0, None
        for i in range(start_text + 1, end):
            d = distance_to_segment(points[i], points[start_text], points[end])
            if d > far:
                far, index_size = d, i
        if index_size is not None and far > tolerance:
            manter[index_size] = True
            stacked += [(start_text, index_size), (index_size, end)]
    return [p for p, m in zip(points, manter) if m]


def simplify_ring(ring: list[list[float]], tolerance: float) -> list[list[float]]:
    # A closed ring has equal ends; split at the point farthest from the start so distance to segment makes sense.
    middle = max(range(len(ring)), key=lambda i: math.dist(ring[i], ring[0]))
    return douglas_peucker(ring[:middle + 1], tolerance)[:-1] + douglas_peucker(ring[middle:], tolerance)


def main(origin: str) -> None:
    data_rows = json.loads(Path(origin).read_text(encoding="utf-8"))
    states = []
    for f in data_rows["features"]:
        if f["properties"].get("iso_a2") != "BR":
            continue
        geometry = f["geometry"]
        polygons = geometry["coordinates"] if geometry["type"] == "MultiPolygon" else [geometry["coordinates"]]
        rings = [simplify_ring(p[0], TOLERANCE_DEGREES) for p in polygons]
        states.append({"type": "Feature", "properties": {"state": f["properties"]["postal"], "name": f["properties"]["name"]},
                    "geometry": {"type": "MultiPolygon", "coordinates": [[a] for a in rings if len(a) >= 4]}})
    collection = {"type": "FeatureCollection", "source": "Natural Earth 1:10m admin-1 (public domain), simplified to 0.01 degree",
               "features": sorted(states, key=lambda u: u["properties"]["state"])}
    OUTPUT.write_text(json.dumps(collection, separators=(",", ":")), encoding="utf-8")
    print(f"{len(states)} UFs, {sum(len(a) for u in states for p in u['geometry']['coordinates'] for a in p)} points, "
          f"{OUTPUT.stat().st_size} bytes")


if __name__ == "__main__":
    main(sys.argv[1])
