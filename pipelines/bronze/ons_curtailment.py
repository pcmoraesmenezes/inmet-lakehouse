"""Bronze of the ONS curtailment: every line as text, per source and year."""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.manifest import latest_by_url

RAW = Path("/Volumes/workspace/inmet/raw/ons_corte")
TABLE = "workspace.bronze.ons_curtailment"

spark = SparkSession.builder.getOrCreate()
# din_instante stays text here: another session time zone would shift the hour written by the source.
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def manifest() -> list[dict]:
    rows = (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
    return latest_by_url([json.loads(row) for row in rows])


def as_text(record: dict):
    df = spark.read.parquet(str(RAW / record["source_file"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns], F.lit(record["source_type"]).alias("source_type"),
                     F.lit(record["year"]).alias("year"), F.lit(record["sha256"]).alias("sha256"))


def load_station_year(source_type: str, year: int, records: list[dict]) -> bool:
    parts = [as_text(r) for r in records]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
    expected = sum(part.count() for part in parts)
    writer_spec = df.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(TABLE):
        writer_spec.mode("overwrite").option("replaceWhere", f"source_type = '{source_type}' AND year = {year}").saveAsTable(TABLE)
    else:
        writer_spec.partitionBy("source_type", "year").saveAsTable(TABLE)
    written = spark.table(TABLE).filter((F.col("source_type") == source_type) & (F.col("year") == year)).count()
    print(f"{source_type} {year}: {written} rows written, {expected} in the {len(records)} files, "
          f"{'OK' if written == expected else 'DIVERGE'}")
    return written == expected


def main() -> None:
    records = manifest()
    parts = sorted({(r["source_type"], r["year"]) for r in records})
    results = [load_station_year(source_type, year, [r for r in records if (r["source_type"], r["year"]) == (source_type, year)])
                  for source_type, year in parts]
    print("\nrestriction reason, in rows:")
    spark.table(TABLE).groupBy("source_type", "cod_razaorestricao").count().orderBy("source_type", "cod_razaorestricao").show()
    if not all(results):
        raise SystemExit("the curtailment bronze differs from the files")


if __name__ == "__main__":
    main()
