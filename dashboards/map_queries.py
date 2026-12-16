"""Queries of the dashboard maps, the same on Postgres and on the lake."""
from dataclasses import dataclass
from decimal import Decimal

from core.fingerprint import sum_sql
from core.monthly_report import SUN_HOURS_OF_FULL_DAY, KJ_PER_KWH, fingerprint_of

# Fewer days than this leaves the station compared over different seasons than the others.
MIN_COMPLETE_DAYS = 330
# Wind is measured day and night: with fewer hours the day leans to one of the two.
WIND_HOURS_OF_FULL_DAY = 18
COORDINATES = {"postgres": ("e.latitude", "e.longitude"), "lakehouse": ("e.lat", "e.lon")}


@dataclass(frozen=True)
class MapSpec:
    source_file: str
    question: str
    reading: str
    unit: str
    column: str
    full_day_filter: str
    # The value of the station is the sum of the measures of complete days divided by this.
    divisor: str
    # Below this the reading is treated as a sensor defect.
    suspect_below: float
    palette: tuple[str, ...]


MAPS = (
    MapSpec("01_solar.png", "Where does the sun shine most in Brazil?", "darker, more sun", "kWh per m²\nper day",
         "m.radiation_kj_m2", f"COUNT(CASE WHEN m.radiation_kj_m2 > 0 THEN 1 END) >= {SUN_HOURS_OF_FULL_DAY}",
         f"COUNT(*) * {KJ_PER_KWH}", 3, ("#fbd9ae", "#e8871e", "#a34a06", "#4a1c02")),
    MapSpec("02_wind.png", "Where is it windiest in Brazil?", "darker, more wind", "metres per\nsecond",
         "m.wind_speed_ms", f"COUNT(m.wind_speed_ms) >= {WIND_HOURS_OF_FULL_DAY}",
         "SUM(hours)", 0.3, ("#cfe3f5", "#5b9bd5", "#1f5f99", "#08264a")),
)


def per_station_sql(map_spec: MapSpec, engine: str, origin: str, year: int) -> str:
    """Returns (station_code, name, state, region, latitude, longitude, sum, divisor, value) of stations with enough days."""
    station = "station_code, name, state, region, latitude, longitude"
    latitude, longitude = COORDINATES[engine]
    by_date = (f"SELECT e.station_code, e.name, e.state, e.region, {latitude} AS latitude, {longitude} AS longitude, "
               f"{sum_sql(map_spec.column, engine)} AS value_sum, COUNT({map_spec.column}) AS hours FROM {origin} "
               f"WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{year + 1}-01-01' "
               f"GROUP BY e.station_code, e.name, e.state, e.region, {latitude}, {longitude}, CAST(m.observed_at_utc AS DATE) "
               f"HAVING {map_spec.full_day_filter}")
    by_station = (f"SELECT {station}, SUM(value_sum) AS value_sum, {map_spec.divisor} AS divisor FROM ({by_date}) d "
                   f"GROUP BY {station} HAVING COUNT(*) >= {MIN_COMPLETE_DAYS}")
    return f"SELECT {station}, value_sum, divisor, value_sum / divisor AS value FROM ({by_station}) s"


def map_fingerprint(records: list[tuple]) -> str:
    """Takes the rows of sql_por_estacao and returns 'stations hash', equal on both engines.

    Uses the sum and the divisor, which are exact: each engine rounds the divided value its own way.
    """
    rows = sorted(f"{r[0]},{Decimal(r[-3]).quantize(Decimal('0.1'))},{int(r[-2])}" for r in records)
    return f"{len(rows)} {fingerprint_of(chr(10).join(rows))}"
