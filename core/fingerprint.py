"""Impressão digital de um ano: contagem e soma de cada medida por estação, no mesmo formato no Postgres e no lake.

Toda medida do INMET tem no máximo uma casa decimal, então somas arredondadas a uma casa em decimal exato
comparam por igualdade entre o real do Postgres e o double do lake.
"""
import hashlib
from decimal import Decimal

from core.transform import MEASURE_COLUMNS

ONE_DECIMAL = Decimal("0.1")


def linha(station_code: str, year: int, linhas: int, somas: list) -> str:
    texto = [format(Decimal(s).quantize(ONE_DECIMAL), "f") if s is not None else "" for s in somas]
    return "|".join([station_code, str(year), str(linhas), *texto])


def resumo(registros: list[tuple]) -> dict[int, str]:
    """Recebe (cod, ano, linhas, *somas) e devolve, por ano, 'estações linhas md5'."""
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
