"""Explores how to link wind and solar generation without CEG: plant groups and rows outside a group."""
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

RAW = Path("/Volumes/workspace/inmet/raw/ons")
GENERATION = "workspace.silver.ons_generation"

spark = SparkSession.builder.getOrCreate()


def relationship():
    records = (RAW / "manifest_registry.jsonl").read_text(encoding="utf-8").splitlines()
    df = spark.read.parquet(str(RAW / json.loads(records[-1])["source_file"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns])


def key_column(column: str):
    return F.upper(F.trim(F.col(column)))


def filled_value(column: str):
    return F.col(column).isNotNull() & ~F.trim(column).isin("", "-")


def main() -> None:
    rel = relationship()
    print(f"relationship: {rel.count()} rows, columns {rel.columns}")
    rel.show(8, truncate=False, vertical=True)

    renewable = spark.table(GENERATION).filter(F.col("plant_type").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
    is_group_row = F.upper("usina").startswith("CONJ")

    print("without CEG and outside a group, the largest:")
    (renewable.filter(F.col("ceg").isNull() & ~is_group_row)
     .groupBy("plant_type", "usina", "id_ons", "state", "dispatch_mode")
     .agg(F.round(F.sum("generation_mw_avg") / 1e6, 2).alias("twh"), F.min("year").alias("de"), F.max("year").alias("ate"))
     .orderBy(F.desc("twh")).show(70, truncate=False))

    plant_groups = (renewable.filter(F.col("ceg").isNull() & is_group_row)
                 .groupBy("plant_type", "id_ons", "usina").agg(F.sum("generation_mw_avg").alias("mwh")).cache())
    total = plant_groups.count()
    found = {}
    for of_generation in ("id_ons", "usina"):
        for column in rel.columns:
            keys_list = rel.select(key_column(column).alias("k")).distinct()
            n = plant_groups.join(keys_list, key_column(of_generation) == F.col("k"), "left_semi").count()
            if n:
                found[(of_generation, column)] = n
    print(f"{total} groups in generation; matching by (generation field, relationship column): {found}")
    if not found or "ceg" not in rel.columns:
        print("no matching column or no CEG column in the relationship: the link needs another way")
        return

    of_generation, column = max(found, key=found.get)
    members = (rel.groupBy(key_column(column).alias("k"))
               .agg(F.count(F.lit(1)).alias("members"), F.sum(filled_value("ceg").cast("int")).alias("with_ceg")))
    link_status = (F.when(F.col("members").isNull(), "outside the relationship")
                .when(F.col("with_ceg") == F.col("members"), "all members with CEG")
                .when(F.col("with_ceg") > 0, "some members with CEG")
                .otherwise("no member with CEG"))
    print(f"coverage linking {of_generation} of generation with {column} of the relationship:")
    (plant_groups.join(members, key_column(of_generation) == F.col("k"), "left")
     .groupBy("plant_type", link_status.alias("link_status"))
     .agg(F.count(F.lit(1)).alias("plant_groups"), F.sum("members").alias("plants"), F.round(F.sum("mwh") / 1e6, 1).alias("twh"))
     .orderBy("plant_type", "link_status").show(truncate=False))


if __name__ == "__main__":
    main()
