"""Postgres side of the monthly report: writes the CSV of each month of the year and prints the hash.

Usage: PG_DB=inmet_br_tuned python -m warehouse.monthly_report 2024 [--lake lake_output.txt]
With --lake, compares with the 'report' lines printed by analysis/monthly_report_lake.py and exits with 1 if any month
differs.
"""
import argparse
import sys
from pathlib import Path

from analysis.stations_outside_state import outside_state
from drills.parity import gold_origin
from core.monthly_report import fingerprint_of, build_csv, month_sql
from warehouse.connection import open_connection

OUTPUT = Path(__file__).resolve().parent.parent / "analysis" / "reports"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("year", type=int)
    parser.add_argument("--lake", type=Path)
    args = parser.parse_args()

    lake = {}
    if args.lake:
        for text in args.lake.read_text().splitlines():
            parts = text.split()
            if parts[:1] == ["report"]:
                lake[parts[1]] = parts[2]

    origin = gold_origin([(station_code, year) for (_, station_code, _), years in outside_state().items() for year, _ in years])
    OUTPUT.mkdir(exist_ok=True)
    differences = 0
    with open_connection(autocommit=True) as con, con.cursor() as cur:
        for month in range(1, 13):
            period = f"{args.year}-{month:02d}"
            cur.execute(month_sql("postgres", origin, args.year, month))
            text = build_csv(cur.fetchall())
            (OUTPUT / f"{period}.csv").write_text(text, encoding="utf-8")
            link_status = ""
            if args.lake:
                link_status = " EQUAL" if lake.get(period) == fingerprint_of(text) else " DIFFERENT"
                differences += link_status == " DIFFERENT"
            print(f"report {period} {fingerprint_of(text)}{link_status}", flush=True)
    if args.lake:
        print(f"{differences} month(s) differ")
    return 1 if differences else 0


if __name__ == "__main__":
    sys.exit(main())
