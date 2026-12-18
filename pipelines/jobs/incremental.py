"""Runs bronze, silver and gold only for the years whose zip changed, and records each year in the run log.

Years in FORCAR or passed as arguments are redone even without a change.
"""
import importlib.util
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from types import SimpleNamespace

FOLDER = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(FOLDER.parents[1]))

from pyspark.sql import SparkSession, functions as F

from analysis import expected_bronze_br
from core import intake
from core.incremental import pending_years
from core.quality import RULES
from core.transform import MEASURE_COLUMNS
from ingest import extract_zip

# Years to redo even without a change, besides the ones passed as arguments.
FORCE: tuple[int, ...] = ()
# Years whose difference to what is published was checked and is valid. It does not waive the file checks.
ACCEPT: tuple[int, ...] = ()
LOG = "workspace.ops.run_log"
LOG_SCHEMA = ("run_id STRING, year INT, sha256 STRING, rows BIGINT, status STRING, error STRING, "
               "duration_s DOUBLE, recorded_at TIMESTAMP")

spark = SparkSession.builder.getOrCreate()


def stage(source_file: str):
    # A new module on each call: the fault test swaps its tables without affecting the job.
    spec = importlib.util.spec_from_file_location(f"etapa_{Path(source_file).parent.name}", FOLDER.parent / source_file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def approved_years() -> dict[int, str]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG} ({LOG_SCHEMA}) USING DELTA")
    latest_records = spark.sql(f"SELECT year, sha256, status FROM {LOG} "
                        f"QUALIFY row_number() OVER (PARTITION BY year ORDER BY recorded_at DESC) = 1").collect()
    return {r.year: r.sha256 for r in latest_records if r.status == "ok"}


def require(ok: bool, what: str) -> None:
    if not ok:
        raise RuntimeError(f"conferencia failed: {what}")


def stages() -> tuple:
    return stage("bronze/inmet_lines.py"), stage("silver/measurement.py"), stage("gold/star_schema.py")


def published_stations(silver, year: int) -> dict:
    if not spark.catalog.tableExists(silver.MEASUREMENT):
        return {}
    rows = {r.station_code: r["count"] for r in
              spark.table(silver.MEASUREMENT).filter(F.col("year") == year).groupBy("station_code").count().collect()}
    nan = float("nan")
    return {r.station_code: SimpleNamespace(lat=nan if r.lat is None else r.lat, lon=nan if r.lon is None else r.lon,
                                   alt=nan if r.alt is None else r.alt, rows=rows.get(r.station_code, 0))
            for r in spark.table(silver.STATION).filter(F.col("year") == year).collect()}


def means_by_year(df) -> list[dict]:
    # An out of range value goes to quarantine and must not shift the mean.
    means = [F.avg(F.when(F.expr(RULES[f"faixa_{c}"]), F.col(c))).alias(c) for c in MEASURE_COLUMNS]
    return [r.asDict() for r in df.groupBy("year").agg(*means).collect()]


def published_reference(silver) -> dict:
    if not spark.catalog.tableExists(silver.MEASUREMENT):
        return {}
    years = means_by_year(spark.table(silver.MEASUREMENT))
    return {c: median(value_list) for c in MEASURE_COLUMNS if (value_list := [a[c] for a in years if a[c] is not None])}


def reject(problems: list[str]) -> None:
    if problems:
        for problem in problems:
            print(f"recusado: {problem}")
        raise intake.IntakeRejected(f"{len(problems)} problem(s) in the delivery; first: {problems[0]}")


def load_station_year(years: list[int], manifest: dict, duration: dict[int, float], modules: tuple, accept: tuple = ()) -> None:
    bronze, silver, gold = modules

    def timed(year: int, work) -> None:
        start = time.monotonic()
        try:
            work()
        finally:
            duration[year] += time.monotonic() - start

    def in_bronze(year: int) -> None:
        by_state, _ = expected_bronze_br.count_year(Path(bronze.RAW) / manifest[year]["source_file"])
        expected_values = {str(year): expected_bronze_br.summarize(by_state)}
        require(bronze.run_year(year, manifest[year], expected_values), f"bronze of {year}")

    def in_gold(year: int) -> None:
        gold.load_fact(year)
        require(gold.check_year(year), f"gold of {year}")

    problems = []

    def at_intake(year: int) -> None:
        file_problems, stations = intake.inspect_delivery(intake.read_zip(Path(bronze.RAW) / manifest[year]["source_file"]))
        problems.extend(f"{year}: {p}" for p in file_problems)
        # A rejected file is left out of the stations read and would look like a vanished station.
        if year not in accept and not file_problems:
            problems.extend(f"{year}: {p}" for p in intake.republication_problems(stations, published_stations(silver, year)))

    for year in years:
        timed(year, lambda: at_intake(year))
    reject(problems)

    bronze.create_table()
    for year in years:
        timed(year, lambda: in_bronze(year))

    # The reference is read before silver rewrites any year.
    reference = published_reference(silver)
    for year in years:
        if year not in accept and reference:
            means = means_by_year(silver.prepare(year))[0]
            problems.extend(f"{year}: {p}" for p in intake.unit_problems(means, reference))
    reject(problems)

    silver.write_stations()
    require(silver.check_stations(), "silver stations")
    silver.create_measurement_table()
    for year in years:
        timed(year, lambda: require(silver.check_year(year, silver.load_year(year)), f"silver of {year}"))

    gold.write_dimensions()
    gold.create_fact_table()
    for year in years:
        timed(year, lambda: in_gold(year))
    # A republished zip may change the versions of a station and orphan the fact of a year that did not change.
    for year in gold.orphan_years():
        in_gold(year)


def record_run(run_id: str, years: list[int], manifest: dict, duration: dict[int, float], error: str | None) -> None:
    fact = {} if error else {
        r.year: r["count"] for r in
        spark.table("workspace.gold.fact_measurement_hourly").groupBy("year").count().collect()}
    now = datetime.now(timezone.utc)
    rows = [(run_id, year, manifest[year]["sha256"], fact.get(year), "error" if error else "ok", error,
               round(duration[year], 1), now) for year in years]
    spark.createDataFrame(rows, schema=LOG_SCHEMA).write.mode("append").saveAsTable(LOG)


def main(forced: tuple[int, ...] = ()) -> None:
    start = time.monotonic()
    manifest = extract_zip.read_manifest(Path("/Volumes/workspace/inmet/raw"))
    years = pending_years(manifest, approved_years(), forced)
    if not years:
        print(f"no year changed: nothing to reprocess ({time.monotonic() - start:.1f} s)")
        return
    print(f"years to reprocess: {years}")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    duration = dict.fromkeys(years, 0.0)
    try:
        load_station_year(years, manifest, duration, stages(), ACCEPT)
    except BaseException as e:
        record_run(run_id, years, manifest, duration, f"{type(e).__name__}: {e}"[:500])
        raise
    record_run(run_id, years, manifest, duration, None)
    print(f"run {run_id}: {len(years)} year(s) in {time.monotonic() - start:.0f} s")


if __name__ == "__main__":
    main(FORCE + tuple(int(a) for a in sys.argv[1:] if a.isdigit()))
