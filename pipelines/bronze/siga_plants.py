"""SIGA bronze as text, and how many of the ONS wind and solar plants it locates."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.source_csv import delta_column_name, file_format

RAW = Path("/Volumes/workspace/inmet/raw")
TABLE = "workspace.bronze.siga_plants"
GENERATION = "workspace.silver.ons_generation"
CEG_CORE_PATTERN = r"\.(\d{6})-"

spark = SparkSession.builder.getOrCreate()


def latest(manifest: Path) -> dict:
    return json.loads(manifest.read_text(encoding="utf-8").splitlines()[-1])


def load_station_year():
    record = latest(RAW / "aneel/manifest.jsonl")
    path = RAW / "aneel" / record["source_file"]
    encoding_name, separator = file_format(path.read_bytes())
    df = (spark.read.option("header", True).option("sep", separator).option("encoding", encoding_name)
          .option("multiLine", True).option("escape", '"').csv(str(path)))
    df = df.toDF(*[delta_column_name(c) for c in df.columns]).withColumn("sha256", F.lit(record["sha256"]))
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE)
    print(f"{encoding_name}, separator {separator!r}")
    return spark.table(TABLE)


def ons_cegs():
    """CEG of the wind and solar plants in generation: the direct ones and those of group members."""
    record = latest(RAW / "ons/manifest_registry.jsonl")
    rel = spark.read.parquet(str(RAW / "ons" / record["source_file"]))
    renewable = spark.table(GENERATION).filter(F.col("plant_type").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
    plant_groups = renewable.select(F.upper(F.trim("id_ons")).alias("is_group")).distinct()
    members = rel.join(plant_groups, F.upper(F.trim("id_ons_conjunto")) == F.col("is_group"), "left_semi").select("ceg")
    return (renewable.select("ceg").union(members).select(F.upper(F.trim("ceg")).alias("ceg"))
            .filter(F.col("ceg").isNotNull() & ~F.col("ceg").isin("", "-")).distinct().cache())


def main() -> None:
    siga = load_station_year()
    print(f"{siga.count()} rows, columns {siga.columns}")
    siga.show(4, truncate=False, vertical=True)

    target = ons_cegs()
    total = target.count()
    found = {}
    for column in siga.columns:
        text = F.upper(F.trim(F.col(f"`{column}`")))
        n = target.join(siga.select(text.alias("ceg")).distinct(), "ceg", "left_semi").count()
        if n:
            found[column] = n
        if "ceg" in column.lower():
            ceg_numbers = siga.select(F.expr(f"try_cast(coalesce(nullif(regexp_extract(`{column}`, r'{CEG_CORE_PATTERN}', 1), ''), "
                                         f"`{column}`) AS bigint)").alias("ceg_number")).distinct()
            by_ceg_number = target.select(F.regexp_extract("ceg", CEG_CORE_PATTERN, 1).cast("bigint").alias("ceg_number"))
            print(f"{column}: {by_ceg_number.join(ceg_numbers, 'ceg_number', 'left_semi').count()} of {total} by the CEG number")
    print(f"{total} ONS CEG; found per column, equal text: {found}")

    for column in [c for c in siga.columns if "coord" in c.lower()]:
        value = F.expr(f"try_cast(replace(`{column}`, ',', '.') AS double)")
        print(f"{column}:")
        siga.agg(F.count(F.lit(1)).alias("rows"), F.sum(value.isNull().cast("int")).alias("empty_rows"),
                 F.sum((value == 0).cast("int")).alias("zeros"), F.min(value).alias("minimum"),
                 F.max(value).alias("maximum")).show()


if __name__ == "__main__":
    main()
