"""Lado lake da rodada paralela: impressão digital de cada ano da ouro.

Rodar no Databricks com ANOS ajustado. Copiar as linhas 'rodada' para um arquivo e passar a drills.parallel_run_postgres --lake.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from core.fingerprint import SUMS, resumo

YEARS = [2023, 2024, 2025]
FATO = "workspace.gold.fact_measurement_hourly"
DIM_ESTACAO = "workspace.gold.dim_station"

spark = SparkSession.builder.getOrCreate()
registros = spark.sql(
    f"SELECT d.station_code, f.year, count(*), {SUMS['lakehouse']} FROM {FATO} f JOIN {DIM_ESTACAO} d USING (station_sk) "
    f"WHERE f.year IN ({', '.join(map(str, YEARS))}) GROUP BY d.station_code, f.year").collect()
for year, texto in resumo([tuple(r) for r in registros]).items():
    print(f"rodada {year} {texto}")
