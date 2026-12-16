"""Lake side of the monthly report: prints the hash of the report of each month of ANO.

Copy the 'report' lines to a file and pass it to warehouse.monthly_report --lake.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import ORIGINS
from core.monthly_report import fingerprint_of, build_csv, month_sql

YEAR = 2024

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")
for month in range(1, 13):
    records = spark.sql(month_sql("lakehouse", ORIGINS["lakehouse"], YEAR, month)).collect()
    print(f"report {YEAR}-{month:02d} {fingerprint_of(build_csv([tuple(r) for r in records]))}")
