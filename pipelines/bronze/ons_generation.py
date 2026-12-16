"""ONS bronze: every line of generation per plant as text, and the profile of what arrived."""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.manifest import latest_by_url

RAW = Path("/Volumes/workspace/inmet/raw/ons")
TABLE = "workspace.bronze.ons_generation"

spark = SparkSession.builder.getOrCreate()
# din_instante stays text here: another session time zone would shift the hour written by the source.
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def manifest() -> list[dict]:
    rows = (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
    return latest_by_url([json.loads(row) for row in rows])


def as_text(record: dict, types: dict[str, list[str]]):
    df = spark.read.parquet(str(RAW / record["source_file"]))
    types.setdefault(", ".join(f"{name} {dtype}" for name, dtype in df.dtypes), []).append(record["url"].rsplit("/", 1)[1])
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns],
                     F.lit(record["year"]).alias("year"), F.lit(record["sha256"]).alias("sha256"))


def load_year(year: int, records: list[dict], types: dict) -> bool:
    # Each file becomes text before the union: the same column changes type from one file to another.
    parts = [as_text(r, types) for r in records]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
    expected = sum(part.count() for part in parts)
    writer_spec = df.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(TABLE):
        writer_spec.mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(TABLE)
    else:
        writer_spec.partitionBy("year").saveAsTable(TABLE)
    written = spark.table(TABLE).filter(F.col("year") == year).count()
    print(f"{year}: {written} rows written, {expected} in the {len(records)} files, "
          f"{'OK' if written == expected else 'DIVERGE'}")
    return written == expected


def profile_rows() -> None:
    t = spark.table(TABLE)
    empty = lambda c: F.col(c).isNull() | (F.trim(c) == "")
    as_number = F.expr("try_cast(val_geracao AS double)")
    print("\npor year:")
    (t.groupBy("year").agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum((F.col("ceg") == "-").cast("int")).alias("ceg_dash"),
        F.sum(empty("ceg").cast("int")).alias("ceg_empty"),
        F.sum(empty("val_geracao").cast("int")).alias("empty_generation"),
        F.sum((~empty("val_geracao") & as_number.isNull()).cast("int")).alias("generation_not_number"),
        F.sum((as_number < 0).cast("int")).alias("negative_generation"),
        F.min("din_instante").alias("de"), F.max("din_instante").alias("ate"))
     .orderBy("year").show(truncate=False))
    print("by plant type:")
    (t.groupBy("nom_tipousina").agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("ceg").alias("cegs"),
                                    F.sum((F.col("ceg") == "-").cast("int")).alias("ceg_dash"), F.max(as_number).alias("max_mw_avg"))
     .orderBy(F.desc("rows")).show(truncate=False))
    repeated = t.groupBy("id_ons", "nom_usina", "ceg", "din_instante").count().filter("count > 1").count()
    print(f"usina e hour repeated: {repeated}")
    # The solar peak tells the time zone: near 12 h is Brasilia time, near 15 h is UTC.
    print("mean solar generation by hour of din_instante:")
    (t.filter(F.col("nom_tipousina").rlike("(?i)fotov|solar"))
     .groupBy(F.hour(F.expr("try_cast(din_instante AS timestamp)")).alias("hour")).agg(F.round(F.avg(as_number), 2).alias("mwmed"))
     .orderBy("hour").show(24))


def main() -> None:
    records, types = manifest(), {}
    years = sorted({r["year"] for r in records})
    results = [load_year(a, [r for r in records if r["year"] == a], types) for a in years]
    print("\ncolumn types per file:")
    for signature, source_files in types.items():
        print(f"{len(source_files)} file(s), such as {source_files[0]}: {signature}")
    profile_rows()
    if not all(results):
        raise SystemExit("the ONS bronze differs from the files in some year")


if __name__ == "__main__":
    main()
