"""Fingerprint of a year: count and sum of each measure per station, in the same format on Postgres and on the lake.

Every INMET measure has at most one decimal place, so sums rounded to one place in exact decimal
compare by equality between the Postgres real and the lake double.
"""
import hashlib
from decimal import Decimal

from core.transform import MEASURE_COLUMNS

ONE_DECIMAL = Decimal("0.1")


def linha(station_code: str, year: int, linhas: int, somas: list) -> str:
    texto = [format(Decimal(s).quantize(ONE_DECIMAL), "f") if s is not None else "" for s in somas]
    return "|".join([station_code, str(year), str(linhas), *texto])


def resumo(registros: list[tuple]) -> dict[int, str]:
    """Takes (station_code, year, rows, *sums) and returns, per year, 'stations rows md5'."""
    por_ano: dict[int, list[str]] = {}
    for station_code, year, n, *somas in registros:
        por_ano.setdefault(int(year), []).append(linha(station_code, int(year), n, somas))
    return {year: f"{len(ls)} {sum(int(l.split('|')[2]) for l in ls)} "
                 f"{hashlib.md5(chr(10).join(sorted(ls)).encode()).hexdigest()}"
            for year, ls in sorted(por_ano.items())}


def sum_sql(coluna: str, motor: str) -> str:
    if motor == "postgres":
        return f"sum(round({coluna}::numeric, 1))"
    return f"sum(cast(round({coluna}, 1) as decimal(14, 1)))"


SUMS = {motor: ", ".join(sum_sql(c, motor) for c in MEASURE_COLUMNS) for motor in ("postgres", "lakehouse")}
