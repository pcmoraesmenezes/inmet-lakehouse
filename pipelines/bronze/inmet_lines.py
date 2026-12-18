"""National bronze: loads every line of the Brazilian CSV files, year by year, into a Delta table, converting nothing."""
import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from analysis import expected_bronze_br
from ingest import extract_zip

RAW = "/Volumes/workspace/inmet/raw"
CSV_DIR = f"{RAW}/zips/csv_br"
TABLE = "workspace.bronze.inmet_lines"
YEARS = None
UF = None
COLUMNS = [f"c{i:02d}" for i in range(20)]
SCHEMA = StructType([StructField(c, StringType(), True) for c in COLUMNS])
# A value that never appears in the data: without it the reader treats an empty field as null and bronze would lose the difference.
NULL_SENTINEL = "__sem_valor__"

spark = SparkSession.builder.getOrCreate()


def create_table() -> None:
    column_names = ", ".join(f"{c} STRING" for c in COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} "
              f"(source_file STRING, state STRING, year INT, ingested_at TIMESTAMP, {column_names}, sha256 STRING) USING DELTA")
    if "sha256" not in spark.table(TABLE).columns:
        spark.sql(f"ALTER TABLE {TABLE} ADD COLUMNS (sha256 STRING)")


def read_year(year: int, sha256: str):
    reading = (
        spark.read.schema(SCHEMA)
        .option("sep", ";")
        .option("encoding", "ISO-8859-1")
        .option("nullValue", NULL_SENTINEL)
        .csv(f"{CSV_DIR}/{year}/*.CSV")
    )
    source_file = F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1)
    return reading.select(
        source_file.alias("source_file"),
        F.regexp_extract(source_file, r"^INMET_[A-Z]+_([A-Z]{2})_", 1).alias("state"),
        F.lit(year).alias("year"),
        F.current_timestamp().alias("ingested_at"),
        *COLUMNS,
        F.lit(sha256).alias("sha256"),
    )


def load_year(year: int, sha256: str, attempts: int = 5, wait: int = 10) -> None:
    # The volume FUSE confirms a write before the file is in cloud storage: a freshly extracted CSV
    # may give FAILED_READ_FILE on the executors. Wait and read the year again until it propagates.
    for attempt in range(1, attempts + 1):
        try:
            (read_year(year, sha256).write.format("delta").mode("overwrite")
             .option("replaceWhere", f"year = {year}").saveAsTable(TABLE))
            return
        except Exception as e:
            if attempt == attempts or "FAILED_READ_FILE" not in str(e):
                raise
            print(f"{year}: read not propagated yet (attempt {attempt}/{attempts}); "
                  f"reading again in {wait * attempt}s")
            time.sleep(wait * attempt)


def expected(expected_values: dict, year: int) -> tuple[int, int]:
    g = expected_values[str(year)]
    if UF is None:
        return g["rows"], g["by_state"]["MG"]["rows"]
    return g["by_state"][UF]["rows"], g["by_state"][UF]["rows"] if UF == "MG" else 0


def check_year(year: int, expected_values: dict) -> bool:
    nos_csv = (spark.read.text(f"{CSV_DIR}/{year}/*.CSV")
               .filter(F.length(F.trim("value")) > 0).count())
    table_name = spark.table(TABLE).filter(F.col("year") == year)
    in_bronze, source_files = table_name.count(), table_name.select("source_file").distinct().count()
    em_mg = table_name.filter(F.col("state") == "MG").count()
    nos_zips, mg_in_zips = expected(expected_values, year)
    ok = in_bronze == nos_csv == nos_zips and em_mg == mg_in_zips
    print(f"{year}: {in_bronze} rows in bronze, {nos_csv} in the CSV files, {nos_zips} in the zips, {source_files} files, "
          f"MG {em_mg} against {mg_in_zips}, {'OK' if ok else 'DIFFERENT'}")
    return ok


def show_headers(years: list[int]) -> None:
    print("\nheaders as they arrived, per year:")
    (spark.table(TABLE).filter(F.col("year").isin(years) & F.col("c00").isin("DATA (YYYY-MM-DD)", "Data"))
     .groupBy("year", "c00", "c01").count().orderBy("year").show(truncate=False))


def run_year(year: int, record: dict, expected_values: dict) -> bool:
    # Extraction skips a file of the same size: a leftover from an older zip would pass as current.
    shutil.rmtree(f"{CSV_DIR}/{year}", ignore_errors=True)
    extract_zip.extract_year(Path(RAW), year, record, Path(CSV_DIR), UF)
    load_year(year, record["sha256"])
    ok = check_year(year, expected_values)
    if ok:
        shutil.rmtree(f"{CSV_DIR}/{year}")
    return ok


def main() -> None:
    create_table()
    manifest = extract_zip.read_manifest(Path(RAW))
    expected_values = json.loads(expected_bronze_br.OUTPUT.read_text(encoding="utf-8"))
    years = YEARS or sorted(manifest)
    results = [run_year(year, manifest[year], expected_values) for year in years]
    show_headers(years)
    if not all(results):
        raise SystemExit("bronze differs from the CSV files or the zips in some year")


if __name__ == "__main__":
    main()
