"""Measures the rigid warehouse: size, reprocessing of the smallest unit and queries per day."""
import re
import time

import psycopg

from warehouse.connection import open_connection
from core.source_files import MG_CSV_DIR
from warehouse.run import process_file

YEAR, STATION, DAY = 2025, "A502", "2025-03-15"
REPETITIONS = 3
DAY_QUERY = ("SELECT count(*) FROM dw.measurement WHERE observed_at_utc >= %s "
                "AND observed_at_utc < %s::date + 1")


def query_time(cur: psycopg.Cursor, sql: str, params: tuple) -> float:
    cur.execute("EXPLAIN (ANALYZE) " + sql, params)
    text = "\n".join(row[0] for row in cur.fetchall())
    return float(re.search(r"Execution Time: ([\d.]+) ms", text).group(1))


def main() -> None:
    with open_connection() as dw, open_connection(autocommit=True) as ctl:
        cur = dw.cursor()
        cur.execute("SELECT count(*), pg_size_pretty(pg_relation_size('dw.measurement')), "
                    "pg_size_pretty(pg_indexes_size('dw.measurement')), pg_size_pretty(pg_database_size(current_database())) "
                    "FROM dw.measurement")
        rows, table_name, index_size, database = cur.fetchone()
        print(f"measurement: {rows} rows, table {table_name}, indexes {index_size}, database {database}")

        source_file = next((MG_CSV_DIR / str(YEAR)).glob(f"*_{STATION}_*.CSV"))
        times = []
        for _ in range(REPETITIONS):
            start = time.perf_counter()
            rewritten = process_file(dw, ctl, YEAR, source_file)
            times.append(time.perf_counter() - start)
        print(f"reprocess {STATION} of {YEAR}, the smallest unit of the ETL: {rewritten} rows, "
              f"{', '.join(f'{t:.2f}s' for t in times)}")

        start = time.perf_counter()
        cur.execute("DELETE FROM dw.measurement WHERE station_code = %s AND observed_at_utc >= %s AND observed_at_utc < %s::date + 1",
                    (STATION, DAY, DAY))
        deleted = cur.rowcount
        dw.rollback()
        print(f"DELETE of 1 day of {STATION} ({deleted} rows, discarded): {(time.perf_counter() - start) * 1000:.1f} ms")

        print(f"1 day query, all stations: {query_time(cur, DAY_QUERY, (DAY, DAY)):.1f} ms")
        by_station = DAY_QUERY + " AND station_code = %s"
        print(f"1 day query, 1 station: {query_time(cur, by_station, (DAY, DAY, STATION)):.1f} ms")


if __name__ == "__main__":
    main()
