"""Runs the ETL of one or more years: transforms and loads each file, recording it in the load table."""
import argparse
import time

import psycopg

from warehouse.load import open_load, load_station_year, fail_load, close_load
from warehouse.connection import open_connection
from core.source_files import read_raw, read_from_zip, list_files
from core.transform import transformar


def from_disk(year: int):
    for path in list_files(year):
        yield path.name, read_raw(path)


def process_file(dw: psycopg.Connection, ctl: psycopg.Connection, year: int, name: str, raw_data: tuple) -> int:
    load_id = open_load(ctl, year, name)
    try:
        station, measurements = transformar(*raw_data)
        load_station_year(dw, year, station, measurements)
    except Exception as error:
        fail_load(ctl, load_id, f"{type(error).__name__}: {error}")
        raise
    close_load(ctl, load_id, len(measurements))
    return len(measurements)


def load_year(dw: psycopg.Connection, ctl: psycopg.Connection, year: int, source_files=None) -> tuple[int, int]:
    source_files = from_disk(year) if source_files is None else source_files
    file_count = total = 0
    for name, raw_data in source_files:
        total += process_file(dw, ctl, year, name, raw_data)
        file_count += 1
    return file_count, total


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, nargs="+", required=True)
    parser.add_argument("--zip", action="store_true", help="read straight from the raw zips instead of work/csv_mg")
    parser.add_argument("--state", help="with --zip, only the files of this state")
    args = parser.parse_args()
    with open_connection() as dw, open_connection(autocommit=True) as ctl:
        for year in args.year:
            start = time.perf_counter()
            source_files, total = load_year(dw, ctl, year, read_from_zip(year, args.state) if args.zip else None)
            seconds = time.perf_counter() - start
            size_mb = ctl.execute("SELECT pg_database_size(current_database()) / 1048576").fetchone()[0]
            print(f"{year}: {source_files} files, {total} rows, {seconds:.1f}s, {total / seconds:.0f} rows/s, "
                  f"database with {size_mb} MB", flush=True)


if __name__ == "__main__":
    main()
