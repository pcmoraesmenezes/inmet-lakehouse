"""Impressão digital de um ano: contagem e soma de cada medida por estação, no mesmo formato no Postgres e no lake.

Toda medida do INMET tem no máximo uma casa decimal, então somas arredondadas a uma casa em decimal exato
comparam por igualdade entre o real do Postgres e o double do lake.
"""
import hashlib
from decimal import Decimal

from etl.transformar import COLUNAS_MEDIDA

UMA_CASA = Decimal("0.1")


def linha(cod: str, ano: int, linhas: int, somas: list) -> str:
    texto = [format(Decimal(s).quantize(UMA_CASA), "f") if s is not None else "" for s in somas]
    return "|".join([cod, str(ano), str(linhas), *texto])


def resumo(registros: list[tuple]) -> dict[int, str]:
    """Recebe (cod, ano, linhas, *somas) e devolve, por ano, 'estações linhas md5'."""
    por_ano: dict[int, list[str]] = {}
    for cod, ano, n, *somas in registros:
        por_ano.setdefault(int(ano), []).append(linha(cod, int(ano), n, somas))
    return {ano: f"{len(ls)} {sum(int(l.split('|')[2]) for l in ls)} "
                 f"{hashlib.md5(chr(10).join(sorted(ls)).encode()).hexdigest()}"
            for ano, ls in sorted(por_ano.items())}


def soma_sql(coluna: str, motor: str) -> str:
    if motor == "postgres":
        return f"sum(round({coluna}::numeric, 1))"
    return f"sum(cast(round({coluna}, 1) as decimal(14, 1)))"


SOMAS = {motor: ", ".join(soma_sql(c, motor) for c in COLUNAS_MEDIDA) for motor in ("postgres", "lakehouse")}
