"""Checks the national load in Postgres against the expected values of the zips: rows per year, MG rows and residual partition.

The database checked is the one in PG_DB. Each CSV has 9 lines that are not measurements (8 of metadata and the header).
Usage: PG_DB=inmet_br_rigid python -m warehouse.check_load_br
"""
import json
import sys
from pathlib import Path

from warehouse.connection import open_connection

EXPECTED_FILE = Path(__file__).resolve().parent.parent / "analysis" / "expected_bronze_br.json"
NON_MEASUREMENT_LINES = 9


def expected() -> dict[int, tuple[int, int]]:
    expected_values = json.loads(EXPECTED_FILE.read_text(encoding="utf-8"))
    return {int(year): (g["rows"] - NON_MEASUREMENT_LINES * g["csv"],
                       g["by_state"]["MG"]["rows"] - NON_MEASUREMENT_LINES * g["by_state"]["MG"]["csv"])
            for year, g in expected_values.items()}


def main() -> None:
    years = {int(a) for a in sys.argv[1:]}
    failed = False
    total = 0
    with open_connection() as dw, dw.cursor() as cur:
        for year, (rows, mg_rows) in sorted(expected().items()):
            if years and year not in years:
                continue
            cur.execute(
                "SELECT count(*), count(*) FILTER (WHERE e.state = 'MG') FROM dw.measurement m JOIN dw.station e USING (station_code) "
                "WHERE m.observed_at_utc >= make_date(%s, 1, 1) AND m.observed_at_utc < make_date(%s + 1, 1, 1)",
                (year, year))
            database_count, mg_in_database = cur.fetchone()
            ok = (database_count, mg_in_database) == (rows, mg_rows)
            failed |= not ok
            total += database_count
            print(f"{year}: {'OK' if ok else 'DIFFERENT'} rows {database_count}/{rows}, MG {mg_in_database}/{mg_rows}")
        cur.execute("SELECT to_regclass('dw.measurement_other') IS NOT NULL")
        residual = 0
        if cur.fetchone()[0]:
            cur.execute("SELECT count(*) FROM dw.measurement_other")
            residual = cur.fetchone()[0]
    failed |= residual != 0
    print(f"total {total}, residual partition with {residual} rows")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
