"""Monthly report per state: the same SQL and the same CSV on Postgres and on the lake.

Means come from the exact decimal sum divided by the count, because AVG over the Postgres real and the lake double
may differ in the last place. Sun is energy per day, which does not change when a station records night as zero or empty.
"""
import csv
import hashlib
import io
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal

from core.fingerprint import sum_sql

HEADER = ["State", "Stations with measures", "Hours with measured wind", "Sun (kWh/m² per day)", "Mean wind (m/s)"]
# A day with fewer sun hours than this is incomplete and would pull the energy down.
SUN_HOURS_OF_FULL_DAY = 10
KJ_PER_KWH = 3600


def month_sql(engine: str, origin: str, year: int, month: int) -> str:
    """The source already applies the gold row rules, so a station with no measure in the month is left out."""
    start, end = date(year, month, 1), date(year + month // 12, month % 12 + 1, 1)
    full_day = f"sun_hours >= {SUN_HOURS_OF_FULL_DAY}"
    by_date = (f"SELECT e.state, e.station_code, CAST(m.observed_at_utc AS DATE) AS day, "
               f"COUNT(CASE WHEN m.radiation_kj_m2 > 0 THEN 1 END) AS sun_hours, "
               f"{sum_sql('m.radiation_kj_m2', engine)} AS radiation, COUNT(m.wind_speed_ms) AS wind_hours, "
               f"{sum_sql('m.wind_speed_ms', engine)} AS vento FROM {origin} "
               f"WHERE m.observed_at_utc >= '{start}' AND m.observed_at_utc < '{end}' "
               f"GROUP BY e.state, e.station_code, CAST(m.observed_at_utc AS DATE)")
    return (f"SELECT state, COUNT(DISTINCT station_code), SUM(wind_hours), SUM(CASE WHEN {full_day} THEN radiation END), "
            f"COUNT(CASE WHEN {full_day} THEN 1 END), SUM(vento) FROM ({by_date}) d GROUP BY state")


def mean_of(value_sum: Decimal | None, counts: int, places: str) -> str:
    if not counts:
        return ""
    return format((Decimal(value_sum) / counts).quantize(Decimal(places), ROUND_HALF_EVEN), "f")


def build_csv(records: list[tuple]) -> str:
    """Takes (state, stations, hours with wind, kJ/m² of complete days, complete days, wind sum)."""
    sink = io.StringIO()
    csv_writer = csv.writer(sink, lineterminator="\n")
    csv_writer.writerow(HEADER)
    for state, stations, wind_hours, radiation, days, wind_sum in sorted(records, key=lambda r: r[0]):
        csv_writer.writerow([state, stations, int(wind_hours), mean_of(radiation, days * KJ_PER_KWH, "0.01"),
                           mean_of(wind_sum, int(wind_hours), "0.001")])
    return sink.getvalue()


def fingerprint_of(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
