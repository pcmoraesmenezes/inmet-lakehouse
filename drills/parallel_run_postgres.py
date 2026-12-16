"""Postgres side of the parallel run: fingerprint of each year with the gold row rules.

Usage: PG_DB=inmet_br_tuned python -m drills.parallel_run_postgres 2023 2024 2025 [--lake lake_output.txt]
With --lake, compares with the 'run' lines printed by drills/parallel_run.py and exits with 1 if any year differs.
"""
import argparse
import sys
from pathlib import Path

from analysis.stations_outside_state import outside_state
from core.fingerprint import SUMS, summary
from drills.parity import gold_origin
from warehouse.connection import open_connection


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("years", nargs="+", type=int)
    parser.add_argument("--lake", type=Path)
    args = parser.parse_args()

    origin = gold_origin([(station_code, year) for (_, station_code, _), years in outside_state().items() for year, _ in years])
    records = []
    with open_connection(autocommit=True) as con, con.cursor() as cur:
        for year in args.years:
            cur.execute(f"SELECT m.station_code, {year}, count(*), {SUMS['postgres']} FROM {origin} "
                        f"WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{year + 1}-01-01' GROUP BY m.station_code")
            records += cur.fetchall()
    postgres = summary(records)

    lake = {}
    if args.lake:
        for text in args.lake.read_text().splitlines():
            parts = text.split()
            if parts[:1] == ["run"]:
                lake[int(parts[1])] = " ".join(parts[2:])

    differences = 0
    for year in args.years:
        link_status = "" if not args.lake else ("IGUAL" if lake.get(year) == postgres.get(year) else "DIVERGE")
        differences += link_status == "DIVERGE"
        print(f"{year} postgres {postgres.get(year)}" + (f" | lake {lake.get(year)} | {link_status}" if args.lake else ""))
    if args.lake:
        print(f"{differences} year(s) differ")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(main())
