"""Rollback drill: republishes one year of the fact with wind in km/h, restores by Delta version and checks by hash.

It changes the real gold table while running. If interrupted, the command printed at the start undoes it.
"""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from benchmarks.queries import ORIGINS
from core.fingerprint import SUMS, summary
from core.monthly_report import fingerprint_of, build_csv, month_sql

YEAR = 2024
LIMIT_S = 300
FACT = "workspace.gold.fact_measurement_hourly"
DIM_STATION = "workspace.gold.dim_station"

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def whole_table() -> dict[int, str]:
    records = spark.sql(f"SELECT d.station_code, f.year, count(*), {SUMS['lakehouse']} FROM {FACT} f "
                          f"JOIN {DIM_STATION} d USING (station_sk) GROUP BY d.station_code, f.year").collect()
    return summary([tuple(r) for r in records])


def report() -> list[str]:
    return [fingerprint_of(build_csv([tuple(r) for r in spark.sql(
        month_sql("lakehouse", ORIGINS["lakehouse"], YEAR, month)).collect()])) for month in range(1, 13)]


def republish_with_error() -> None:
    wrong = spark.table(FACT).filter(F.col("year") == YEAR).withColumn("wind_speed_ms", F.col("wind_speed_ms") * 3.6)
    wrong.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {YEAR}").saveAsTable(FACT)


def main() -> None:
    table_before, report_before = whole_table(), report()
    version = spark.sql(f"DESCRIBE HISTORY {FACT} LIMIT 1").first()["version"]
    undo = f"RESTORE TABLE {FACT} TO VERSION AS OF {version}"
    print(f"version before: {version} | to undo by hand: {undo}")
    try:
        republish_with_error()
        changed_count = sum(a != d for a, d in zip(report_before, report()))
        print(f"republished with error: {changed_count} of 12 reports changed")
    finally:
        start = time.perf_counter()
        spark.sql(undo)
        restaurar_s = time.perf_counter() - start
        print(f"restored to version {version} in {restaurar_s:.1f} s")

    table_equal, report_equal = whole_table() == table_before, report() == report_before
    total_seconds = time.perf_counter() - start
    approved = changed_count == 12 and table_equal and report_equal and total_seconds < LIMIT_S
    print(f"rollback restaurar {restaurar_s:.1f} s | restaurar e check {total_seconds:.1f} s")
    print(f"table rollback {'EQUAL' if table_equal else 'DIFFERENT'} ({len(table_before)} years) | "
          f"reports {'EQUAL' if report_equal else 'DIFFERENT'} | {'PASSED' if approved else 'FAILED'}")
    if not approved:
        raise SystemExit("the rollback drill failed")


if __name__ == "__main__":
    main()
