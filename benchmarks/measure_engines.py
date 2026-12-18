"""Times the Q1 to Q8 suite on a Postgres database: wall clock with the whole result brought to the client.

Usage: PG_DB=inmet_br_tuned python -m benchmarks.measure_engines BR
"""
import json
import sys
from pathlib import Path

import psycopg

from benchmarks.queries import read_suite, build_query
from benchmarks.measure import measure_query
from warehouse.connection import open_connection

YEAR = 2024
TIMEOUT_S = 300
OUTPUT = Path(__file__).resolve().parent / "results"


def available_ram_mb() -> int:
    with open("/proc/meminfo") as meminfo:
        return next(int(row.split()[1]) // 1024 for row in meminfo if row.startswith("MemAvailable"))


def main() -> None:
    scope = sys.argv[1]
    with open_connection(autocommit=True) as con, con.cursor() as cur:
        cur.execute(f"SET statement_timeout = {TIMEOUT_S * 1000}")
        cur.execute("SELECT current_database(), pg_size_pretty(pg_database_size(current_database())), "
                    "current_setting('shared_buffers')")
        database, size_of, shared_buffers = cur.fetchone()
        result = {"engine": "postgres", "database": database, "scope": scope, "year": YEAR, "size_of": size_of,
                     "shared_buffers": shared_buffers, "available_ram_mb": available_ram_mb(), "consultas": {}}

        for q, query in read_suite().items():
            sql = build_query(query["sql"], "postgres", scope, YEAR)

            def execute_query() -> int:
                cur.execute(sql)
                return len(cur.fetchall())

            measure = measure_query(execute_query, (psycopg.errors.QueryCanceled,))
            result["consultas"][q] = measure
            print(f"{database} {scope} {q}: {measure['rows']} rows, {measure['execucoes']} runs, "
                  f"p50 {measure.get('p50_s')} s, p95 {measure.get('p95_s')} s, "
                  f"{'TIMED OUT ' + str(TIMEOUT_S) + ' s' if measure['timed_out'] else 'over 10 s' if measure['over_10s'] else 'within 10 s'}",
                  flush=True)

    OUTPUT.mkdir(exist_ok=True)
    (OUTPUT / f"postgres_{database}_{scope}.json").write_text(json.dumps(result, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
