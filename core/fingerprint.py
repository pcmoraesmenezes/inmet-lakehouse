"""Fingerprint of a year: count and sum of each measure per station, in the same format on Postgres and on the lake.

Every INMET measure has at most one decimal place, so sums rounded to one place in exact decimal
compare by equality between the Postgres real and the lake double.
"""
import hashlib
from decimal import Decimal

from core.transform import MEASURE_COLUMNS

ONE_DECIMAL = Decimal("0.1")


def row(station_code: str, year: int, rows: int, sums: list) -> str:
    text = [format(Decimal(s).quantize(ONE_DECIMAL), "f") if s is not None else "" for s in sums]
    return "|".join([station_code, str(year), str(rows), *text])


def summary(records: list[tuple]) -> dict[int, str]:
    """Takes (station_code, year, rows, *sums) and returns, per year, 'stations rows md5'."""
    by_year: dict[int, list[str]] = {}
    for station_code, year, n, *sums in records:
        by_year.setdefault(int(year), []).append(row(station_code, int(year), n, sums))
    return {year: f"{len(ls)} {sum(int(l.split('|')[2]) for l in ls)} "
                 f"{hashlib.md5(chr(10).join(sorted(ls)).encode()).hexdigest()}"
            for year, ls in sorted(by_year.items())}


def sum_sql(column: str, engine: str) -> str:
    if engine == "postgres":
        return f"sum(round({column}::numeric, 1))"
    return f"sum(cast(round({column}, 1) as decimal(14, 1)))"


SUMS = {engine: ", ".join(sum_sql(c, engine) for c in MEASURE_COLUMNS) for engine in ("postgres", "lakehouse")}
