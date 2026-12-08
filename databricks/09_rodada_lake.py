"""Lado lake da rodada paralela: impressão digital de cada ano da ouro.

Rodar no Databricks com ANOS ajustado. Copiar as linhas 'rodada' para um arquivo e passar a analise.rodada_postgres --lake.
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession

from analise.impressao import SOMAS, resumo

ANOS = [2023, 2024, 2025]
FATO = "workspace.inmet.gold_fato_medicao_hora"
DIM_ESTACAO = "workspace.inmet.gold_dim_estacao"

spark = SparkSession.builder.getOrCreate()
registros = spark.sql(
    f"SELECT d.cod, f.ano, count(*), {SOMAS['lakehouse']} FROM {FATO} f JOIN {DIM_ESTACAO} d USING (estacao_sk) "
    f"WHERE f.ano IN ({', '.join(map(str, ANOS))}) GROUP BY d.cod, f.ano").collect()
for ano, texto in resumo([tuple(r) for r in registros]).items():
    print(f"rodada {ano} {texto}")
