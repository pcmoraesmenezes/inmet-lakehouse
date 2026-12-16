"""Injects the 8 faults into a copy of three real stations and checks each is detected and never reaches gold.

Runs the real pipeline pointed at the test schema; the production tables are not touched.
"""
import hashlib
import importlib.util
import shutil
import sys
import zipfile
from collections import defaultdict
from pathlib import Path

FOLDER = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(FOLDER.parent))

from pyspark.sql import SparkSession

from core import intake
from drills import faults
from ingest import extract_zip

SCHEMA = "workspace.drill_faults"
VOLUME = Path("/Volumes/workspace/inmet/raw")
TEST_RAW = VOLUME / "faults_found"
YEAR = 2024
STATIONS = ("A502", "A505", "A507")

spark = SparkSession.builder.getOrCreate()
spec = importlib.util.spec_from_file_location("incremental", FOLDER.parent / "pipelines/jobs/incremental.py")
incremental = importlib.util.module_from_spec(spec)
spec.loader.exec_module(incremental)


def test_stages(label: str) -> tuple:
    bronze, silver, gold = incremental.stages()
    bronze.RAW, bronze.CSV_DIR, bronze.TABLE = str(TEST_RAW), f"{TEST_RAW}/csv_{label}", f"{SCHEMA}.bronze"
    silver.BRONZE, silver.STATION = bronze.TABLE, f"{SCHEMA}.station_year"
    silver.MEASUREMENT, silver.QUARANTINE = f"{SCHEMA}.measurement", f"{SCHEMA}.quarantine"
    gold.STATION_YEAR, gold.MEASUREMENT = silver.STATION, silver.MEASUREMENT
    gold.DIM_STATION, gold.DIM_DATE = f"{SCHEMA}.dim_station", f"{SCHEMA}.dim_date"
    gold.DIM_HOUR, gold.FACT = f"{SCHEMA}.dim_hour", f"{SCHEMA}.fact"
    return bronze, silver, gold


def sample_files() -> dict[str, bytes]:
    record = extract_zip.read_manifest(VOLUME)[YEAR]
    return {name: content for name, content in intake.read_zip(VOLUME / record["source_file"])
            if "_MG_" in name and name.split("_")[3] in STATIONS}


def deliver(source_files: dict[str, bytes], label: str) -> None:
    # The volume rejects the random writes a zip needs: build it on local disk and copy it.
    location = Path(f"/tmp/falhas_{label}.zip")
    with zipfile.ZipFile(location, "w", zipfile.ZIP_DEFLATED) as z:
        for name, content in source_files.items():
            z.writestr(name, content)
    shutil.copyfile(location, TEST_RAW / f"{label}.zip")
    record = {"source_file": f"{label}.zip", "sha256": hashlib.sha256(location.read_bytes()).hexdigest()}
    incremental.load_station_year([YEAR], {YEAR: record}, defaultdict(float), test_stages(label))


def in_gold():
    return spark.sql(f"SELECT count(*) AS rows, round(sum(air_temp_c), 1) AS temperature, "
                     f"round(sum(wind_speed_ms), 1) AS vento, max(air_temp_c) AS highest, "
                     f"(SELECT round(sum(alt), 2) FROM {SCHEMA}.dim_station) AS altitude FROM {SCHEMA}.fact").first()


def main() -> None:
    spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {SCHEMA}")
    shutil.rmtree(TEST_RAW, ignore_errors=True)
    TEST_RAW.mkdir()
    good = sample_files()
    deliver(good, "base")
    base = in_gold()
    result = []
    for fault in faults.FAULTS:
        name, how = fault.__name__, ""
        try:
            deliver(fault(good), name)
        except intake.IntakeRejected as e:
            how = f"year rejected: {e}"
        else:
            reasons = spark.sql(f"SELECT reasons FROM {SCHEMA}.quarantine").collect()
            if reasons:
                how = f"quarantine: {sorted({m.reasons for m in reasons})}"
        now = in_gold()
        if name == "out_of_range_value":
            is_clean = now.rows == base.rows - 1 and now.highest <= 60
        else:
            is_clean = now == base
        result.append((name, bool(how), is_clean))
        print(f"\n{name}: {how or 'NOT DETECTED'} | gold {'without the fault' if is_clean else 'CONTAMINATED'}\n")
    detected, clean_count = sum(d for _, d, _ in result), sum(l for _, _, l in result)
    print(f"{detected} of {len(result)} detected, {len(result) - clean_count} reached gold")
    if detected < len(result) or clean_count < len(result):
        raise SystemExit("alguma fault passou")


if __name__ == "__main__":
    main()
