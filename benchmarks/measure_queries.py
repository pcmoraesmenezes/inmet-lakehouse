"""Times the Q1 to Q8 suite on the lakehouse: wall clock with the result collected on the driver.

Runs as a notebook. Prints one line per query and, at the end of each scope, the JSON to keep in benchmarks/results/.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import read_suite, build_query
from benchmarks.measure import measure_query

FACT = "workspace.gold.fact_measurement_hourly"
SCOPES = ("MG", "BR")
YEAR = 2024

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")

detail = spark.sql(f"DESCRIBE DETAIL {FACT}").first()
fact_rows = spark.table(FACT).count()
print(f"fact: {fact_rows} rows, {detail.sizeInBytes / 1024 ** 2:.0f} MB in {detail.numFiles} files")

for scope in SCOPES:
    result = {"engine": "lakehouse", "database": FACT, "scope": scope, "year": YEAR, "fact_rows": fact_rows,
                 "size_mb": round(detail.sizeInBytes / 1024 ** 2), "consultas": {}}
    for q, query in read_suite().items():
        sql = build_query(query["sql"], "lakehouse", scope, YEAR)
        measure = measure_query(lambda: len(spark.sql(sql).collect()))
        result["consultas"][q] = measure
        print(f"lakehouse {scope} {q}: {measure['rows']} rows, {measure['execucoes']} runs, "
              f"p50 {measure['p50_s']} s, p95 {measure['p95_s']} s, {'over 10 s' if measure['over_10s'] else 'within 10 s'}")
    print(json.dumps(result, ensure_ascii=False))
