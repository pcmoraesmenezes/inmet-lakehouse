"""State outlines, point inside an outline and distance between coordinates, with the standard library only."""
import json
import math
from pathlib import Path

OUTLINE = Path(__file__).resolve().parent / "data" / "mg_outline.geojson"
OUTLINES = Path(__file__).resolve().parent / "data" / "state_outlines.geojson"
EARTH_RADIUS_KM = 6371.0
KM_PER_DEGREE = 111.195
BORDER_TOLERANCE_KM = 10


def load_outline() -> list[list[tuple[float, float]]]:
    geometry = json.loads(OUTLINE.read_text(encoding="utf-8"))["features"][0]["geometry"]
    polygons = geometry["coordinates"] if geometry["type"] == "MultiPolygon" else [geometry["coordinates"]]
    return [[tuple(p) for p in polygon[0]] for polygon in polygons]


def load_outlines() -> dict[str, list[list[tuple[float, float]]]]:
    features = json.loads(OUTLINES.read_text(encoding="utf-8"))["features"]
    return {f["properties"]["state"]: [[tuple(p) for p in polygon[0]] for polygon in f["geometry"]["coordinates"]]
            for f in features}


def inside(lon: float, lat: float, rings: list[list[tuple[float, float]]]) -> bool:
    return any(_inside_ring(lon, lat, ring) for ring in rings)


def _inside_ring(lon: float, lat: float, ring: list[tuple[float, float]]) -> bool:
    matches = 0
    for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]):
        if (y1 > lat) != (y2 > lat) and lon < x1 + (lat - y1) * (x2 - x1) / (y2 - y1):
            matches += 1
    return matches % 2 == 1


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def distance_to_segment(p: tuple[float, float], a: tuple[float, float], b: tuple[float, float]) -> float:
    dx, dy = b[0] - a[0], b[1] - a[1]
    if dx == dy == 0:
        return math.dist(p, a)
    t = max(0.0, min(1.0, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / (dx * dx + dy * dy)))
    return math.dist(p, (a[0] + t * dx, a[1] + t * dy))


def distance_to_border_km(lon: float, lat: float, rings: list[list[tuple[float, float]]]) -> float:
    scale = math.cos(math.radians(lat))
    point = (lon * scale, lat)
    degrees = min(distance_to_segment(point, (x1 * scale, y1), (x2 * scale, y2))
                for ring in rings for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]))
    return degrees * KM_PER_DEGREE


def is_in_state(lon: float, lat: float, rings: list[list[tuple[float, float]]]) -> bool:
    # The simplified outline and the 1:10m coast leave coastal or border stations a few km outside the polygon.
    return inside(lon, lat, rings) or distance_to_border_km(lon, lat, rings) <= BORDER_TOLERANCE_KM
