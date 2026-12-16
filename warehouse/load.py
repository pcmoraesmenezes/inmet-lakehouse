"""Load: writes station and measurement to Postgres overwriting the year, and records each load."""
import psycopg

from core.transform import MEASURE_COLUMNS

SQL_COPY = f"COPY dw.medicao (station_code, observed_at_utc, {', '.join(MEASURE_COLUMNS)}) FROM STDIN"
STATION_SQL = """
    INSERT INTO dw.estacao (station_code, name, state, region, latitude, longitude, altitude, founded_on)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (station_code) DO UPDATE SET
        name = EXCLUDED.name, state = EXCLUDED.state, region = EXCLUDED.region,
        latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
        altitude = EXCLUDED.altitude, founded_on = EXCLUDED.founded_on
"""


def carregar(dw: psycopg.Connection, year: int, estacao: tuple, medicoes: list[tuple]) -> None:
    with dw.transaction(), dw.cursor() as cur:
        cur.execute(STATION_SQL, estacao)
        cur.execute(
            "DELETE FROM dw.medicao WHERE station_code = %s "
            "AND observed_at_utc >= make_date(%s, 1, 1) AND observed_at_utc < make_date(%s + 1, 1, 1)",
            (estacao[0], year, year),
        )
        with cur.copy(SQL_COPY) as copia:
            for linha in medicoes:
                copia.write_row(linha)


def open_load(ctl: psycopg.Connection, year: int, arquivo: str) -> int:
    return ctl.execute(
        "INSERT INTO dw.carga (year, arquivo) VALUES (%s, %s) RETURNING id", (year, arquivo)
    ).fetchone()[0]


def close_load(ctl: psycopg.Connection, carga_id: int, linhas: int) -> None:
    ctl.execute("UPDATE dw.carga SET status = 'ok', linhas = %s, fim = now() WHERE id = %s",
                (linhas, carga_id))


def fail_load(ctl: psycopg.Connection, carga_id: int, erro: str) -> None:
    ctl.execute("UPDATE dw.carga SET status = 'erro', erro = %s, fim = now() WHERE id = %s",
                (erro, carga_id))
