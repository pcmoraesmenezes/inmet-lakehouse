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
        return "dia"
    if hour_utc >= NIGHT_HOURS_UTC[0] or hour_utc <= NIGHT_HOURS_UTC[1]:
        return "noite"
    return "transicao"


def decimal(texto: str) -> float | None:
    try:
        return float(texto.replace(",", "."))
    except ValueError:
        return None


def valor(texto: str) -> str | None:
    return None if texto in ("", "-9999") else texto.replace(",", ".")


def pick_format(texto: str, formatos: tuple[str, ...]) -> str:
    for formato in formatos:
        try:
            datetime.strptime(texto, formato)
            return formato
        except ValueError:
            continue
    raise ValueError(f"unknown date format: {texto!r}")


def transformar(metadados: list[str], dados: list[list[str]]) -> tuple[tuple, list[tuple]]:
    region, state, name, station_code, lat, lon, alt, fundacao = metadados
    formato_fundacao = pick_format(fundacao, FOUNDING_FORMATS)
    estacao = (station_code, name, state, region, decimal(lat), decimal(lon), decimal(alt),
               datetime.strptime(fundacao, formato_fundacao).date())
    formato_hora = pick_format(f"{dados[0][0]} {dados[0][1]}", DATETIME_FORMATS)
    medicoes = [
        (station_code, datetime.strptime(f"{l[0]} {l[1]}", formato_hora),
         *(valor(v) for v in l[2:2 + len(MEASURE_COLUMNS)]))
        for l in dados
    ]
    return estacao, medicoes
