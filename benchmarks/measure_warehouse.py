"""Measures the rigid warehouse: size, reprocessing of the smallest unit and queries per day."""
import re
import time

import psycopg

from warehouse.connection import abrir
from core.source_files import MG_CSV_DIR
from warehouse.run import processar

ANO, ESTACAO, DIA = 2025, "A502", "2025-03-15"
REPETICOES = 3
CONSULTA_DIA = ("SELECT count(*) FROM dw.medicao WHERE observed_at_utc >= %s "
                "AND observed_at_utc < %s::date + 1")


def tempo_da_consulta(cur: psycopg.Cursor, sql: str, params: tuple) -> float:
    cur.execute("EXPLAIN (ANALYZE) " + sql, params)
    texto = "\n".join(linha[0] for linha in cur.fetchall())
    return float(re.search(r"Execution Time: ([\d.]+) ms", texto).group(1))


def main() -> None:
    with abrir() as dw, abrir(autocommit=True) as ctl:
        cur = dw.cursor()
        cur.execute("SELECT count(*), pg_size_pretty(pg_relation_size('dw.medicao')), "
                    "pg_size_pretty(pg_indexes_size('dw.medicao')), pg_size_pretty(pg_database_size(current_database())) "
                    "FROM dw.medicao")
        linhas, tabela, indice, banco = cur.fetchone()
        print(f"measurement: {linhas} rows, table {tabela}, indexes {indice}, database {banco}")

        arquivo = next((MG_CSV_DIR / str(ANO)).glob(f"*_{ESTACAO}_*.CSV"))
        tempos = []
        for _ in range(REPETICOES):
            inicio = time.perf_counter()
            regravadas = processar(dw, ctl, ANO, arquivo)
            tempos.append(time.perf_counter() - inicio)
        print(f"reprocess {ESTACAO} of {ANO}, the smallest unit of the ETL: {regravadas} rows, "
              f"{', '.join(f'{t:.2f}s' for t in tempos)}")

        inicio = time.perf_counter()
        cur.execute("DELETE FROM dw.medicao WHERE station_code = %s AND observed_at_utc >= %s AND observed_at_utc < %s::date + 1",
                    (ESTACAO, DIA, DIA))
        apagadas = cur.rowcount
        dw.rollback()
        print(f"DELETE of 1 day of {ESTACAO} ({apagadas} rows, discarded): {(time.perf_counter() - inicio) * 1000:.1f} ms")

        print(f"1 day query, all stations: {tempo_da_consulta(cur, CONSULTA_DIA, (DIA, DIA)):.1f} ms")
        por_estacao = CONSULTA_DIA + " AND station_code = %s"
        print(f"1 day query, 1 station: {tempo_da_consulta(cur, por_estacao, (DIA, DIA, ESTACAO)):.1f} ms")


if __name__ == "__main__":
    main()
