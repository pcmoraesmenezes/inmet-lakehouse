"""Checks each lake table against the contract of its layer: columns and types, nulls, key, rules and freshness.

Runs as a notebook. Prints OK or the list of failures per table and ends with the total.
"""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.contracts import LAYERS, load_station_year
from core.transform import MEASURE_COLUMNS

MANIFEST = "/Volumes/workspace/inmet/raw/manifest.jsonl"
STATION_YEAR = "workspace.silver.station_year"
DIM_STATION = "workspace.gold.dim_station"

spark = SparkSession.builder.getOrCreate()
manifest_years = {json.loads(row)["year"] for row in Path(MANIFEST).read_text().splitlines() if row.strip()}


def check(table_name: str, contract: dict) -> list[str]:
    df = spark.table(table_name)
    faults_found = []
    actual = {c.name: c.dataType.simpleString() for c in df.schema}
    expected = {c["name"]: c["type"] for c in contract["columns"]}
    if actual != expected:
        faults_found.append(f"columns: only in the table {sorted(actual.keys() - expected.keys())}, "
                      f"only in the contract {sorted(expected.keys() - actual.keys())}, "
                      f"different type {sorted(n for n in actual.keys() & expected.keys() if actual[n] != expected[n])}")

    non_null = [c["name"] for c in contract["columns"] if not c["nullable"] and c["name"] in actual]
    counts = df.agg(F.count(F.lit(1)).alias("_lines"),
                      *[F.count(F.when(F.col(n).isNull(), 1)).alias(n) for n in non_null]).first().asDict()
    faults_found += [f"{n}: {counts[n]} nulls" for n in non_null if counts[n]]

    if "key" in contract:
        repeated = counts["_lines"] - df.select(*contract["key"]).distinct().count()
        if repeated:
            faults_found.append(f"key {contract['key']}: {repeated} repeated rows")

    rules = contract.get("rules", {})
    if rules.get("any_measure"):
        empty_rows = df.filter(~reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in MEASURE_COLUMNS])).count()
        if empty_rows:
            faults_found.append(f"{empty_rows} rows without any measure")
    if "max_radiation_kj_m2" in rules:
        above = df.filter(F.col("radiation_kj_m2") > rules["max_radiation_kj_m2"]).count()
        if above:
            faults_found.append(f"{above} radiation values above {rules['max_radiation_kj_m2']}")
    if rules.get("only_station_years_in_state"):
        outside = spark.table(STATION_YEAR).filter(~F.col("in_state")).select("station_code", "year")
        in_gold = (df.join(spark.table(DIM_STATION).select("station_sk", "station_code"), "station_sk")
                   .join(outside, ["station_code", "year"]).count())
        if in_gold:
            faults_found.append(f"{in_gold} station-year rows outside their state")

    if contract.get("freshness") == "manifest_years":
        years = {row.year for row in df.select("year").distinct().collect()}
        if years != manifest_years:
            faults_found.append(f"freshness: missing {sorted(manifest_years - years)}, extra {sorted(years - manifest_years)}")
    return faults_found


total = 0
for layer in LAYERS:
    for table_name, contract in load_station_year(layer).items():
        faults_found = check(table_name, contract)
        total += len(faults_found)
        print(f"{layer} {table_name}: {'OK' if not faults_found else 'FAILED'}")
        for fault in faults_found:
            print(f"   {fault}")
print(f"{total} failure(s) against the contracts; manifest years: {sorted(manifest_years)}")
