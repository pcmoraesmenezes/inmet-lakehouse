"""Lake side of the monthly report: prints the hash of the report of each month of ANO.

Copy the 'report' lines to a file and pass it to warehouse.monthly_report --lake.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import ORIGENS
from core.monthly_report import impressao, build_csv, month_sql

ANO = 2024

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
for mes in range(1, 13):
    registros = spark.sql(month_sql("lakehouse", ORIGENS["lakehouse"], ANO, mes)).collect()
    print(f"report {ANO}-{mes:02d} {impressao(build_csv([tuple(r) for r in registros]))}")
