"""Checks the national load in Postgres against the expected values of the zips: rows per year, MG rows and residual partition.

The database checked is the one in PG_DB. Each CSV has 9 lines that are not measurements (8 of metadata and the header).
Usage: PG_DB=inmet_br_rigid python -m warehouse.check_load_br
"""
import json
import sys
from pathlib import Path

from warehouse.connection import abrir

GABARITO = Path(__file__).resolve().parent.parent / "analysis" / "expected_bronze_br.json"
NON_MEASUREMENT_LINES = 9


def esperado() -> dict[int, tuple[int, int]]:
    gabarito = json.loads(GABARITO.read_text(encoding="utf-8"))
    return {int(year): (g["linhas"] - NON_MEASUREMENT_LINES * g["csv"],
                       g["por_uf"]["MG"]["linhas"] - NON_MEASUREMENT_LINES * g["por_uf"]["MG"]["csv"])
            for year, g in gabarito.items()}


def main() -> None:
    anos = {int(a) for a in sys.argv[1:]}
    falhou = False
    total = 0
    with abrir() as dw, dw.cursor() as cur:
        for year, (linhas, linhas_mg) in sorted(esperado().items()):
            if anos and year not in anos:
                continue
            cur.execute(
                "SELECT count(*), count(*) FILTER (WHERE e.state = 'MG') FROM dw.medicao m JOIN dw.estacao e USING (station_code) "
                "WHERE m.observed_at_utc >= make_date(%s, 1, 1) AND m.observed_at_utc < make_date(%s + 1, 1, 1)",
                (year, year))
            no_banco, mg_no_banco = cur.fetchone()
            ok = (no_banco, mg_no_banco) == (linhas, linhas_mg)
            falhou |= not ok
            total += no_banco
            print(f"{year}: {'OK' if ok else 'DIFFERENT'} rows {no_banco}/{linhas}, MG {mg_no_banco}/{linhas_mg}")
        cur.execute("SELECT to_regclass('dw.medicao_outros') IS NOT NULL")
        residual = 0
        if cur.fetchone()[0]:
            cur.execute("SELECT count(*) FROM dw.medicao_outros")
            residual = cur.fetchone()[0]
    falhou |= residual != 0
    print(f"total {total}, residual partition with {residual} rows")
    sys.exit(1 if falhou else 0)


if __name__ == "__main__":
    main()
