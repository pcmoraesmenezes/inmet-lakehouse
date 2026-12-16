"""Transform: converts the raw text into the types of the rigid warehouse, for the V1, V2 and V3 formats."""
from datetime import datetime

MEASURE_COLUMNS = [
    "precip_mm", "pressure_mb", "pressure_max_mb", "pressure_min_mb", "radiation_kj_m2",
    "air_temp_c", "dew_point_c", "temp_max_c", "temp_min_c", "dew_point_max_c",
    "dew_point_min_c", "humidity_max_pct", "humidity_min_pct", "humidity_pct", "wind_direction_deg",
    "wind_gust_ms", "wind_speed_ms",
]
FOUNDING_FORMATS = ("%Y-%m-%d", "%d/%m/%y")
DAY_HOURS_UTC = (10, 20)
NIGHT_HOURS_UTC = (23, 8)
LOCAL_OFFSET_H = -3
DATETIME_FORMATS = ("%Y-%m-%d %H:%M", "%Y/%m/%d %H%M UTC")


def day_period(hour_utc: int) -> str:
    if DAY_HOURS_UTC[0] <= hour_utc <= DAY_HOURS_UTC[1]:
        return "day"
    if hour_utc >= NIGHT_HOURS_UTC[0] or hour_utc <= NIGHT_HOURS_UTC[1]:
        return "night"
    return "twilight"


def decimal(text: str) -> float | None:
    try:
        return float(text.replace(",", "."))
    except ValueError:
        return None


def value(text: str) -> str | None:
    return None if text in ("", "-9999") else text.replace(",", ".")


def pick_format(text: str, formats: tuple[str, ...]) -> str:
    for file_format in formats:
        try:
            datetime.strptime(text, file_format)
            return file_format
        except ValueError:
            continue
    raise ValueError(f"unknown date format: {text!r}")


def transformar(metadata: list[str], data_rows: list[list[str]]) -> tuple[tuple, list[tuple]]:
    region, state, name, station_code, lat, lon, alt, founded_text = metadata
    founding_format = pick_format(founded_text, FOUNDING_FORMATS)
    station = (station_code, name, state, region, decimal(lat), decimal(lon), decimal(alt),
               datetime.strptime(founded_text, founding_format).date())
    time_format = pick_format(f"{data_rows[0][0]} {data_rows[0][1]}", DATETIME_FORMATS)
    measurements = [
        (station_code, datetime.strptime(f"{l[0]} {l[1]}", time_format),
         *(value(v) for v in l[2:2 + len(MEASURE_COLUMNS)]))
        for l in data_rows
    ]
    return station, measurements
