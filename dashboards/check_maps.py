"""Os dois mapas do painel no lake: tempo, impressão digital e o SQL de cada conjunto de dados do painel AI/BI.

Copiar as linhas 'mapa' para comparar com as de analysis.maps, que lê o Postgres.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import ORIGENS
from dashboards.map_queries import MAPAS, resumo_do_mapa, sql_por_estacao
from benchmarks.measure import medir_consulta

ANO = 2024

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
for mapa in MAPAS:
    sql = sql_por_estacao(mapa, "lakehouse", ORIGENS["lakehouse"], ANO)
    print(f"mapa {mapa.arquivo} {resumo_do_mapa([tuple(r) for r in spark.sql(sql).collect()])}")
    medida = medir_consulta(lambda: len(spark.sql(sql).collect()))
    print(f"tempo {mapa.arquivo} p95 {medida['p95_s']} s, {'passa de 10 s' if medida['passa_de_10s'] else 'ate 10 s'}")
    print(f"-- {mapa.pergunta}\nSELECT name AS estacao, state, latitude, longitude, ROUND(valor, 2) AS valor "
          f"FROM ({sql}) t WHERE valor >= {mapa.suspeito_abaixo_de}\n")
