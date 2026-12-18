"""Rules a measurement must meet to be published."""
from core.transform import MEASURE_COLUMNS

# Limits of what is physically possible, wide on purpose: silver includes a station in Antarctica.
LIMITS_BY_PREFIX = {
    "precip": (0, 200),
    "pressure": (500, 1100),
    # The ceiling is the radiation that reaches the top of the atmosphere in one hour.
    "radiation": (0, 5000),
    "air_temp": (-90, 60),
    "temp": (-90, 60),
    "dew_point": (-90, 60),
    "humidity": (0, 100),
    "wind_direction": (0, 360),
    "wind_gust": (0, 120),
    "wind_speed": (0, 100),
}
# Above this the problem is the whole file, and publishing what is left would erase a good year.
MAX_QUARANTINE_FRACTION = 0.01


def limits_of(column: str) -> tuple[int, int]:
    return next(band for prefix, band in LIMITS_BY_PREFIX.items() if column.startswith(prefix))


def in_range_rule(column: str) -> str:
    # A Delta CHECK counts null as a violation, and a missing measure is valid.
    minimum, maximum = limits_of(column)
    return f"{column} IS NULL OR {column} BETWEEN {minimum} AND {maximum}"


RULES = {"without_code": "station_code IS NOT NULL AND station_code <> ''",
          **{f"faixa_{column}": in_range_rule(column) for column in MEASURE_COLUMNS}}
