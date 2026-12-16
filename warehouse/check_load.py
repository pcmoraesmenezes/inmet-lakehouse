"""Checks the load of a year against the CSV files: rows, stations and, per column, count and sum."""
import argparse
import csv
import sys

import psycopg

from warehouse.connection import abrir
from core.source_files import read_raw, list_files
from core.transform import MEASURE_COLUMNS

SUM_TOLERANCE = 1e-6


def from_csv(year: int) -> tuple[int, int, list[int], list[float]]:
    arquivos = list_files(year)
    linhas, contagem, soma = 0, [0] * len(MEASURE_COLUMNS), [0.0] * len(MEASURE_COLUMNS)
    for caminho in arquivos:
        _, dados = read_raw(caminho)
        linhas += len(dados)
        for l in dados:
            for i, v in enumerate(l[2:2 + len(MEASURE_COLUMNS)]):
                if v not in ("", "-9999"):
                    contagem[i] += 1
                    soma[i] += float(v.replace(",", "."))
    return linhas, len(arquivos), contagem, soma


def from_database(cur: psycopg.Cursor, year: int) -> tuple[int, int, list[int], list[float]]:
    agregados = ", ".join(f"count({c}), coalesce(sum({c}::double precision), 0)" for c in MEASURE_COLUMNS)
    cur.execute(
        f"SELECT count(*), count(DISTINCT station_code), {agregados} FROM dw.medicao "
        "WHERE EXTRACT(year FROM observed_at_utc) = %s", (year,))
    linha = cur.fetchone()
    return linha[0], linha[1], list(linha[2::2]), list(linha[3::2])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("anos", type=int, nargs="+")
    anos = parser.parse_args().anos
    falhou = False
    with abrir() as dw, dw.cursor() as cur:
        for year in anos:
            csv_linhas, csv_est, csv_cont, csv_soma = from_csv(year)
            db_linhas, db_est, db_cont, db_soma = from_database(cur, year)
            dif = max((abs(a - b) / max(abs(a), 1e-9) for a, b in zip(csv_soma, db_soma)), default=0)
            ok = (csv_linhas, csv_est, csv_cont) == (db_linhas, db_est, db_cont) and dif < SUM_TOLERANCE
            falhou |= not ok
            print(f"{year}: {'OK' if ok else 'DIFFERENT'} rows {db_linhas}/{csv_linhas}, stations {db_est}/{csv_est}, "
                  f"counts per column {'equal' if csv_cont == db_cont else 'DIFFERENT'}, "
                  f"largest relative difference of the sums {dif:.1e}")
    sys.exit(1 if falhou else 0)


if __name__ == "__main__":
    main()
