"""Cronometra a suíte Q1 a Q8 num banco Postgres: tempo de parede com o resultado inteiro trazido ao cliente.

Uso: PG_DB=inmet_br_ajustado python -m benchmarks.measure_engines BR
"""
import json
import sys
from pathlib import Path

import psycopg

from benchmarks.queries import ler_suite, montar
from benchmarks.measure import medir_consulta
from warehouse.connection import abrir

ANO = 2024
TIMEOUT_S = 300
SAIDA = Path(__file__).resolve().parent / "results"


def ram_disponivel_mb() -> int:
    with open("/proc/meminfo") as meminfo:
        return next(int(linha.split()[1]) // 1024 for linha in meminfo if linha.startswith("MemAvailable"))


def main() -> None:
    escopo = sys.argv[1]
    with abrir(autocommit=True) as con, con.cursor() as cur:
        cur.execute(f"SET statement_timeout = {TIMEOUT_S * 1000}")
        cur.execute("SELECT current_database(), pg_size_pretty(pg_database_size(current_database())), "
                    "current_setting('shared_buffers')")
        banco, tamanho, shared_buffers = cur.fetchone()
        resultado = {"motor": "postgres", "banco": banco, "escopo": escopo, "year": ANO, "tamanho": tamanho,
                     "shared_buffers": shared_buffers, "ram_disponivel_mb": ram_disponivel_mb(), "consultas": {}}

        for q, consulta in ler_suite().items():
            sql = montar(consulta["sql"], "postgres", escopo, ANO)

            def executar() -> int:
                cur.execute(sql)
                return len(cur.fetchall())

            medida = medir_consulta(executar, (psycopg.errors.QueryCanceled,))
            resultado["consultas"][q] = medida
            print(f"{banco} {escopo} {q}: {medida['linhas']} linhas, {medida['execucoes']} execucoes, "
                  f"p50 {medida.get('p50_s')} s, p95 {medida.get('p95_s')} s, "
                  f"{'ESTOUROU ' + str(TIMEOUT_S) + ' s' if medida['estourou_timeout'] else 'passa de 10 s' if medida['passa_de_10s'] else 'ate 10 s'}",
                  flush=True)

    SAIDA.mkdir(exist_ok=True)
    (SAIDA / f"postgres_{banco}_{escopo}.json").write_text(json.dumps(resultado, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
