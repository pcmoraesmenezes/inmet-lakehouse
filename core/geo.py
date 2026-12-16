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
    geometria = json.loads(OUTLINE.read_text(encoding="utf-8"))["features"][0]["geometry"]
    poligonos = geometria["coordinates"] if geometria["type"] == "MultiPolygon" else [geometria["coordinates"]]
    return [[tuple(p) for p in poligono[0]] for poligono in poligonos]


def load_outlines() -> dict[str, list[list[tuple[float, float]]]]:
    features = json.loads(OUTLINES.read_text(encoding="utf-8"))["features"]
    return {f["properties"]["state"]: [[tuple(p) for p in poligono[0]] for poligono in f["geometry"]["coordinates"]]
            for f in features}


def dentro(lon: float, lat: float, aneis: list[list[tuple[float, float]]]) -> bool:
    return any(_inside_ring(lon, lat, anel) for anel in aneis)


def _inside_ring(lon: float, lat: float, anel: list[tuple[float, float]]) -> bool:
    cruzamentos = 0
    for (x1, y1), (x2, y2) in zip(anel, anel[1:] + anel[:1]):
        if (y1 > lat) != (y2 > lat) and lon < x1 + (lat - y1) * (x2 - x1) / (y2 - y1):
            cruzamentos += 1
    return cruzamentos % 2 == 1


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


def distance_to_border_km(lon: float, lat: float, aneis: list[list[tuple[float, float]]]) -> float:
    escala = math.cos(math.radians(lat))
    ponto = (lon * escala, lat)
    graus = min(distance_to_segment(ponto, (x1 * escala, y1), (x2 * escala, y2))
                for anel in aneis for (x1, y1), (x2, y2) in zip(anel, anel[1:] + anel[:1]))
    return graus * KM_PER_DEGREE


def is_in_state(lon: float, lat: float, aneis: list[list[tuple[float, float]]]) -> bool:
    # The simplified outline and the 1:10m coast leave coastal or border stations a few km outside the polygon.
    return dentro(lon, lat, aneis) or distance_to_border_km(lon, lat, aneis) <= BORDER_TOLERANCE_KM
