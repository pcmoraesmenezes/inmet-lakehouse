"""Lado lake do relatório mensal: imprime o hash do relatório de cada mês de ANO.

Copiar as linhas 'relatorio' para um arquivo e passar a warehouse.monthly_report --lake.
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession

from benchmarks.queries import ORIGENS
from core.monthly_report import impressao, montar_csv, sql_do_mes

ANO = 2024

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
for mes in range(1, 13):
    registros = spark.sql(sql_do_mes("lakehouse", ORIGENS["lakehouse"], ANO, mes)).collect()
    print(f"relatorio {ANO}-{mes:02d} {impressao(montar_csv([tuple(r) for r in registros]))}")
