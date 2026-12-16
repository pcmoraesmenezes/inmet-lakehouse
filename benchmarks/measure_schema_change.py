"""Measures the cost of changing the measurement schema, on a scratch copy so the baseline is not touched."""
import threading
import time

import psycopg

from warehouse.connection import abrir

COPIA = "dw.medicao_teste"
ESPERA_LEITOR_S = 1.0


def medir(rotulo: str, ctl: psycopg.Connection, sql: str) -> float:
    inicio = time.perf_counter()
    try:
        ctl.execute(sql)
        resultado = f"{time.perf_counter() - inicio:.2f} s"
    except psycopg.Error as erro:
        resultado = f"failed in {time.perf_counter() - inicio:.2f} s: {str(erro).splitlines()[0]}"
    print(f"{rotulo}: {resultado}")
    return time.perf_counter() - inicio


def tamanho(ctl: psycopg.Connection) -> str:
    return ctl.execute(f"SELECT pg_size_pretty(pg_total_relation_size('{COPIA}'))").fetchone()[0]


def troca_de_tipo_com_leitor(ctl: psycopg.Connection) -> None:
    espera: list[float] = []

    def leitor() -> None:
        time.sleep(ESPERA_LEITOR_S)
        with abrir(autocommit=True) as outra:
            inicio = time.perf_counter()
            outra.execute(f"SELECT count(*) FROM {COPIA} WHERE station_code = 'A502'").fetchone()
            espera.append(time.perf_counter() - inicio)

    fio = threading.Thread(target=leitor)
    fio.start()
    medir("ALTER COLUMN pressure_mb TYPE double precision (reescreve a tabela)", ctl,
          f"ALTER TABLE {COPIA} ALTER COLUMN pressure_mb TYPE double precision")
    fio.join()
    print(f"  consulta de 1 estacao feita 1 s depois do inicio do ALTER esperou {espera[0]:.2f} s")


def main() -> None:
    with abrir(autocommit=True) as ctl:
        ctl.execute(f"DROP TABLE IF EXISTS {COPIA}")
        try:
            medir("copy the measurements to the test table", ctl, f"CREATE TABLE {COPIA} (LIKE dw.medicao INCLUDING ALL)")
            medir("  carregar a copia", ctl, f"INSERT INTO {COPIA} SELECT * FROM dw.medicao")
            print(f"size of the copy: {tamanho(ctl)}")
            medir("ADD COLUMN new_sensor real (nulls the old rows)", ctl, f"ALTER TABLE {COPIA} ADD COLUMN new_sensor real")
            medir("ADD COLUMN flag smallint NOT NULL DEFAULT 0", ctl, f"ALTER TABLE {COPIA} ADD COLUMN flag smallint NOT NULL DEFAULT 0")
            troca_de_tipo_com_leitor(ctl)
            medir("ADD CONSTRAINT CHECK (precip_mm >= 0) validating the rows", ctl,
                  f"ALTER TABLE {COPIA} ADD CONSTRAINT precip_nao_negativa CHECK (precip_mm >= 0)")
            antes = tamanho(ctl)
            medir("UPDATE sensor_novo = 0 em todas as linhas (preencher o historico)", ctl, f"UPDATE {COPIA} SET sensor_novo = 0")
            print(f"tamanho antes e depois do UPDATE: {antes} e {tamanho(ctl)}")
        finally:
            ctl.execute(f"DROP TABLE IF EXISTS {COPIA}")
        existe = ctl.execute("SELECT to_regclass('dw.medicao_teste')").fetchone()[0]
        print(f"copia removida: {existe is None}")


if __name__ == "__main__":
    main()
