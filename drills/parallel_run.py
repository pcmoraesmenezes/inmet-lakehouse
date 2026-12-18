"""Lake side of the parallel run: fingerprint of each gold year.

Run on Databricks with ANOS adjusted. Copy the 'run' lines to a file and pass it to drills.parallel_run_postgres --lake.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from core.fingerprint import SUMS, summary

YEARS = [2023, 2024, 2025]
FACT = "workspace.gold.fact_measurement_hourly"
DIM_STATION = "workspace.gold.dim_station"

spark = SparkSession.builder.getOrCreate()
records = spark.sql(
    f"SELECT d.station_code, f.year, count(*), {SUMS['lakehouse']} FROM {FACT} f JOIN {DIM_STATION} d USING (station_sk) "
    f"WHERE f.year IN ({', '.join(map(str, YEARS))}) GROUP BY d.station_code, f.year").collect()
for year, text in summary([tuple(r) for r in records]).items():
    print(f"run {year} {text}")
