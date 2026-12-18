"""Measures the cost of changing the measurement schema, on a scratch copy so the baseline is not touched."""
import threading
import time

import psycopg

from warehouse.connection import open_connection

SCRATCH_COPY = "dw.measurement_scratch"
READER_WAIT_S = 1.0


def measure_time(label: str, ctl: psycopg.Connection, sql: str) -> float:
    start = time.perf_counter()
    try:
        ctl.execute(sql)
        result = f"{time.perf_counter() - start:.2f} s"
    except psycopg.Error as error:
        result = f"failed in {time.perf_counter() - start:.2f} s: {str(error).splitlines()[0]}"
    print(f"{label}: {result}")
    return time.perf_counter() - start


def size_of(ctl: psycopg.Connection) -> str:
    return ctl.execute(f"SELECT pg_size_pretty(pg_total_relation_size('{SCRATCH_COPY}'))").fetchone()[0]


def type_change_with_reader(ctl: psycopg.Connection) -> None:
    wait: list[float] = []

    def reader() -> None:
        time.sleep(READER_WAIT_S)
        with open_connection(autocommit=True) as other:
            start = time.perf_counter()
            other.execute(f"SELECT count(*) FROM {SCRATCH_COPY} WHERE station_code = 'A502'").fetchone()
            wait.append(time.perf_counter() - start)

    thread = threading.Thread(target=reader)
    thread.start()
    measure_time("ALTER COLUMN pressure_mb TYPE double precision (reescreve a table_name)", ctl,
          f"ALTER TABLE {SCRATCH_COPY} ALTER COLUMN pressure_mb TYPE double precision")
    thread.join()
    print(f"  query de 1 station feita 1 s after do start do ALTER esperou {wait[0]:.2f} s")


def main() -> None:
    with open_connection(autocommit=True) as ctl:
        ctl.execute(f"DROP TABLE IF EXISTS {SCRATCH_COPY}")
        try:
            measure_time("copy the measurements to the test table", ctl, f"CREATE TABLE {SCRATCH_COPY} (LIKE dw.measurement INCLUDING ALL)")
            measure_time("  load the copy", ctl, f"INSERT INTO {SCRATCH_COPY} SELECT * FROM dw.measurement")
            print(f"size of the copy: {size_of(ctl)}")
            measure_time("ADD COLUMN new_sensor real (nulls the old rows)", ctl, f"ALTER TABLE {SCRATCH_COPY} ADD COLUMN new_sensor real")
            measure_time("ADD COLUMN flag smallint NOT NULL DEFAULT 0", ctl, f"ALTER TABLE {SCRATCH_COPY} ADD COLUMN flag smallint NOT NULL DEFAULT 0")
            type_change_with_reader(ctl)
            measure_time("ADD CONSTRAINT CHECK (precip_mm >= 0) validating the rows", ctl,
                  f"ALTER TABLE {SCRATCH_COPY} ADD CONSTRAINT precip_not_negative CHECK (precip_mm >= 0)")
            before = size_of(ctl)
            measure_time("UPDATE new_sensor = 0 em all_rows as rows (preencher o historico)", ctl, f"UPDATE {SCRATCH_COPY} SET new_sensor = 0")
            print(f"size_of before e after do UPDATE: {before} e {size_of(ctl)}")
        finally:
            ctl.execute(f"DROP TABLE IF EXISTS {SCRATCH_COPY}")
        exists_flag = ctl.execute("SELECT to_regclass('dw.measurement_scratch')").fetchone()[0]
        print(f"copy removed: {exists_flag is None}")


if __name__ == "__main__":
    main()
