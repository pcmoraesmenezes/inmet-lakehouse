"""The two dashboard maps on the lake: time, fingerprint and the SQL of each AI/BI dataset.

Copy the 'map' lines to compare with those of analysis.maps, which reads Postgres.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession

from benchmarks.queries import ORIGINS
from dashboards.map_queries import MAPS, map_fingerprint, per_station_sql
from benchmarks.measure import measure_query

YEAR = 2024

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")
for map_spec in MAPS:
    sql = per_station_sql(map_spec, "lakehouse", ORIGINS["lakehouse"], YEAR)
    print(f"map {map_spec.source_file} {map_fingerprint([tuple(r) for r in spark.sql(sql).collect()])}")
    measure = measure_query(lambda: len(spark.sql(sql).collect()))
    print(f"time {map_spec.source_file} p95 {measure['p95_s']} s, {'over 10 s' if measure['over_10s'] else 'within 10 s'}")
    print(f"-- {map_spec.question}\nSELECT name AS station, state, latitude, longitude, ROUND(value, 2) AS value "
          f"FROM ({sql}) t WHERE value >= {map_spec.suspect_below}\n")
