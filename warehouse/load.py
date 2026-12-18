"""Load: writes station and measurement to Postgres overwriting the year, and records each load."""
import psycopg

from core.transform import MEASURE_COLUMNS

SQL_COPY = f"COPY dw.measurement (station_code, observed_at_utc, {', '.join(MEASURE_COLUMNS)}) FROM STDIN"
STATION_SQL = """
    INSERT INTO dw.station (station_code, name, state, region, latitude, longitude, altitude, founded_on)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (station_code) DO UPDATE SET
        name = EXCLUDED.name, state = EXCLUDED.state, region = EXCLUDED.region,
        latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
        altitude = EXCLUDED.altitude, founded_on = EXCLUDED.founded_on
"""


def load_station_year(dw: psycopg.Connection, year: int, station: tuple, measurements: list[tuple]) -> None:
    with dw.transaction(), dw.cursor() as cur:
        cur.execute(STATION_SQL, station)
        cur.execute(
            "DELETE FROM dw.measurement WHERE station_code = %s "
            "AND observed_at_utc >= make_date(%s, 1, 1) AND observed_at_utc < make_date(%s + 1, 1, 1)",
            (station[0], year, year),
        )
        with cur.copy(SQL_COPY) as copy_stream:
            for row in measurements:
                copy_stream.write_row(row)


def open_load(ctl: psycopg.Connection, year: int, source_file: str) -> int:
    return ctl.execute(
        "INSERT INTO dw.load (year, source_file) VALUES (%s, %s) RETURNING id", (year, source_file)
    ).fetchone()[0]


def close_load(ctl: psycopg.Connection, load_id: int, rows: int) -> None:
    ctl.execute("UPDATE dw.load SET status = 'ok', row_count = %s, finished_at = now() WHERE id = %s",
                (rows, load_id))


def fail_load(ctl: psycopg.Connection, load_id: int, error: str) -> None:
    ctl.execute("UPDATE dw.load SET status = 'error', error_message = %s, finished_at = now() WHERE id = %s",
                (error, load_id))
