"""Roda o ETL de um ou mais anos: transforma e carrega cada arquivo, registrando na carga."""
import argparse
import time

import psycopg

from warehouse.load import open_load, carregar, fail_load, close_load
from warehouse.connection import abrir
from core.source_files import read_raw, read_from_zip, list_files
from core.transform import transformar


def from_disk(year: int):
    for caminho in list_files(year):
        yield caminho.name, read_raw(caminho)


def processar(dw: psycopg.Connection, ctl: psycopg.Connection, year: int, name: str, bruto: tuple) -> int:
    carga_id = open_load(ctl, year, name)
    try:
        estacao, medicoes = transformar(*bruto)
        carregar(dw, year, estacao, medicoes)
    except Exception as erro:
        fail_load(ctl, carga_id, f"{type(erro).__name__}: {erro}")
        raise
    close_load(ctl, carga_id, len(medicoes))
    return len(medicoes)


def load_year(dw: psycopg.Connection, ctl: psycopg.Connection, year: int, arquivos=None) -> tuple[int, int]:
    arquivos = from_disk(year) if arquivos is None else arquivos
    quantos = total = 0
    for name, bruto in arquivos:
        total += processar(dw, ctl, year, name, bruto)
        quantos += 1
    return quantos, total


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, nargs="+", required=True)
    parser.add_argument("--zip", action="store_true", help="le direto dos zips do raw, em vez de work/csv_mg")
    parser.add_argument("--state", help="com --zip, so os arquivos desta UF")
    args = parser.parse_args()
    with abrir() as dw, abrir(autocommit=True) as ctl:
        for year in args.year:
            inicio = time.perf_counter()
            arquivos, total = load_year(dw, ctl, year, read_from_zip(year, args.state) if args.zip else None)
            segundos = time.perf_counter() - inicio
            tamanho_mb = ctl.execute("SELECT pg_database_size(current_database()) / 1048576").fetchone()[0]
            print(f"{year}: {arquivos} arquivos, {total} linhas, {segundos:.1f}s, {total / segundos:.0f} linhas/s, "
                  f"banco com {tamanho_mb} MB", flush=True)


if __name__ == "__main__":
    main()
