"""Checks the load of a year against the CSV files: rows, stations and, per column, count and sum."""
import argparse
import csv
import sys

import psycopg

from warehouse.connection import open_connection
from core.source_files import read_raw, list_files
from core.transform import MEASURE_COLUMNS

SUM_TOLERANCE = 1e-6


def from_csv(year: int) -> tuple[int, int, list[int], list[float]]:
    source_files = list_files(year)
    rows, counts, value_sum = 0, [0] * len(MEASURE_COLUMNS), [0.0] * len(MEASURE_COLUMNS)
    for path in source_files:
        _, data_rows = read_raw(path)
        rows += len(data_rows)
        for l in data_rows:
            for i, v in enumerate(l[2:2 + len(MEASURE_COLUMNS)]):
                if v not in ("", "-9999"):
                    counts[i] += 1
                    value_sum[i] += float(v.replace(",", "."))
    return rows, len(source_files), counts, value_sum


def from_database(cur: psycopg.Cursor, year: int) -> tuple[int, int, list[int], list[float]]:
    aggregates = ", ".join(f"count({c}), coalesce(sum({c}::double precision), 0)" for c in MEASURE_COLUMNS)
    cur.execute(
        f"SELECT count(*), count(DISTINCT station_code), {aggregates} FROM dw.measurement "
        "WHERE EXTRACT(year FROM observed_at_utc) = %s", (year,))
    row = cur.fetchone()
    return row[0], row[1], list(row[2::2]), list(row[3::2])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("years", type=int, nargs="+")
    years = parser.parse_args().years
    failed = False
    with open_connection() as dw, dw.cursor() as cur:
        for year in years:
            csv_rows, csv_stations, csv_counts, csv_sums = from_csv(year)
            db_rows, db_stations, db_counts, db_sums = from_database(cur, year)
            difference = max((abs(a - b) / max(abs(a), 1e-9) for a, b in zip(csv_sums, db_sums)), default=0)
            ok = (csv_rows, csv_stations, csv_counts) == (db_rows, db_stations, db_counts) and difference < SUM_TOLERANCE
            failed |= not ok
            print(f"{year}: {'OK' if ok else 'DIFFERENT'} rows {db_rows}/{csv_rows}, stations {db_stations}/{csv_stations}, "
                  f"counts per column {'equal' if csv_counts == db_counts else 'DIFFERENT'}, "
                  f"largest relative difference of the sums {difference:.1e}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
