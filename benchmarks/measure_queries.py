"""Times the Q1 to Q8 suite on the lakehouse: wall clock with the result collected on the driver.

Runs as a notebook. Prints one line per query and, at the end of each scope, the JSON to keep in benchmarks/results/.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import ler_suite, montar
from benchmarks.measure import medir_consulta

FATO = "workspace.gold.fact_measurement_hourly"
ESCOPOS = ("MG", "BR")
ANO = 2024

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

detalhe = spark.sql(f"DESCRIBE DETAIL {FATO}").first()
linhas_fato = spark.table(FATO).count()
print(f"fact: {linhas_fato} rows, {detalhe.sizeInBytes / 1024 ** 2:.0f} MB in {detalhe.numFiles} files")

for escopo in ESCOPOS:
    resultado = {"motor": "lakehouse", "banco": FATO, "escopo": escopo, "year": ANO, "linhas_fato": linhas_fato,
                 "tamanho_mb": round(detalhe.sizeInBytes / 1024 ** 2), "consultas": {}}
    for q, consulta in ler_suite().items():
        sql = montar(consulta["sql"], "lakehouse", escopo, ANO)
        medida = medir_consulta(lambda: len(spark.sql(sql).collect()))
        resultado["consultas"][q] = medida
        print(f"lakehouse {escopo} {q}: {medida['linhas']} rows, {medida['execucoes']} runs, "
              f"p50 {medida['p50_s']} s, p95 {medida['p95_s']} s, {'over 10 s' if medida['passa_de_10s'] else 'within 10 s'}")
    print(json.dumps(resultado, ensure_ascii=False))
