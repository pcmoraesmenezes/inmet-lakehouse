"""One scheduler tick: delivers the next MG year to the warehouse, simulating the yearly INMET publication."""
import sys
import time
from datetime import datetime

from warehouse.connection import open_connection
from core.source_files import MG_CSV_DIR
from warehouse.run import load_year


def next_year(ctl) -> int | None:
    years = sorted(int(p.name) for p in MG_CSV_DIR.iterdir() if p.is_dir())
    completed = {a for (a,) in ctl.execute("SELECT year FROM dw.delivery WHERE completed_at IS NOT NULL")}
    return next((a for a in years if a not in completed), None)


def main() -> int:
    now = datetime.now().astimezone().isoformat(timespec="seconds")
    with open_connection() as dw, open_connection(autocommit=True) as ctl:
        year = next_year(ctl)
        if year is None:
            print(f"{now} nada a deliver")
            return 0
        ctl.execute("INSERT INTO dw.delivery (year) VALUES (%s) ON CONFLICT (year) DO NOTHING", (year,))
        start = time.perf_counter()
        try:
            source_files, total = load_year(dw, ctl, year)
        except Exception as error:
            print(f"{now} delivery of {year} failed, will retry on the next tick: {type(error).__name__}: {error}")
            return 1
        ctl.execute("UPDATE dw.delivery SET completed_at = now() WHERE year = %s", (year,))
        print(f"{now} delivery of {year} done: {source_files} files, {total} rows, {time.perf_counter() - start:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
