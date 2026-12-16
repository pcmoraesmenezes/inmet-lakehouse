"""Lado Postgres da rodada paralela: impressão digital de cada ano com as regras de linha da ouro.

Uso: PG_DB=inmet_br_ajustado python -m drills.parallel_run_postgres 2023 2024 2025 [--lake saida_do_lake.txt]
Com --lake, compara com as linhas 'rodada' impressas por drills/parallel_run.py e sai com 1 se algum ano divergir.
"""
import argparse
import sys
from pathlib import Path

from analysis.stations_outside_state import fora_da_uf
from core.fingerprint import SUMS, resumo
from drills.parity import origem_da_ouro
from warehouse.connection import abrir


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("anos", nargs="+", type=int)
    parser.add_argument("--lake", type=Path)
    args = parser.parse_args()

    origem = origem_da_ouro([(station_code, year) for (_, station_code, _), anos in fora_da_uf().items() for year, _ in anos])
    registros = []
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for year in args.anos:
            cur.execute(f"SELECT m.station_code, {year}, count(*), {SUMS['postgres']} FROM {origem} "
                        f"WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{year + 1}-01-01' GROUP BY m.station_code")
            registros += cur.fetchall()
    postgres = resumo(registros)

    lake = {}
    if args.lake:
        for texto in args.lake.read_text().splitlines():
            partes = texto.split()
            if partes[:1] == ["rodada"]:
                lake[int(partes[1])] = " ".join(partes[2:])

    divergencias = 0
    for year in args.anos:
        situacao = "" if not args.lake else ("IGUAL" if lake.get(year) == postgres.get(year) else "DIVERGE")
        divergencias += situacao == "DIVERGE"
        print(f"{year} postgres {postgres.get(year)}" + (f" | lake {lake.get(year)} | {situacao}" if args.lake else ""))
    if args.lake:
        print(f"{divergencias} ano(s) com divergência")
    return 1 if divergencias else 0


if __name__ == "__main__":
    sys.exit(main())
