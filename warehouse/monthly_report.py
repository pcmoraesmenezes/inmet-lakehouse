"""Lado Postgres do relatório mensal: grava o CSV de cada mês do ano e imprime o hash.

Uso: PG_DB=inmet_br_ajustado python -m warehouse.monthly_report 2024 [--lake saida_do_lake.txt]
Com --lake, compara com as linhas 'relatorio' impressas por analysis/monthly_report_lake.py e sai com 1 se algum mês
divergir.
"""
import argparse
import sys
from pathlib import Path

from analysis.stations_outside_state import fora_da_uf
from drills.parity import origem_da_ouro
from core.monthly_report import impressao, build_csv, month_sql
from warehouse.connection import abrir

SAIDA = Path(__file__).resolve().parent.parent / "analysis" / "reports"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("year", type=int)
    parser.add_argument("--lake", type=Path)
    args = parser.parse_args()

    lake = {}
    if args.lake:
        for texto in args.lake.read_text().splitlines():
            partes = texto.split()
            if partes[:1] == ["relatorio"]:
                lake[partes[1]] = partes[2]

    origem = origem_da_ouro([(station_code, year) for (_, station_code, _), anos in fora_da_uf().items() for year, _ in anos])
    SAIDA.mkdir(exist_ok=True)
    divergencias = 0
    with abrir(autocommit=True) as con, con.cursor() as cur:
        for mes in range(1, 13):
            periodo = f"{args.year}-{mes:02d}"
            cur.execute(month_sql("postgres", origem, args.year, mes))
            texto = build_csv(cur.fetchall())
            (SAIDA / f"{periodo}.csv").write_text(texto, encoding="utf-8")
            situacao = ""
            if args.lake:
                situacao = " IGUAL" if lake.get(periodo) == impressao(texto) else " DIVERGE"
                divergencias += situacao == " DIVERGE"
            print(f"relatorio {periodo} {impressao(texto)}{situacao}", flush=True)
    if args.lake:
        print(f"{divergencias} mês(es) com divergência")
    return 1 if divergencias else 0


if __name__ == "__main__":
    sys.exit(main())
