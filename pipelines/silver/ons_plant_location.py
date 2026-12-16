"""Writes the link between wind and solar generation and plant location, and measures how much energy it covers."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from core import geo
from core import plants
from core.dimension import to_native

RAW = Path("/Volumes/workspace/inmet/raw")
GENERATION = "workspace.silver.ons_generation"
SIGA = "workspace.bronze.siga_plants"
TABLE = "workspace.silver.ons_plant_location"
SCHEMA_STRUCT = ("unit string, origin string, ceg string, ceg_core bigint, start date, end date, siga_name string, "
           "siga_state string, lat double, lon double, capacity_kw double, has_coordinates boolean, inside_state boolean")

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def generation_by_month() -> pd.DataFrame:
    df = (spark.table(GENERATION).filter(F.col("plant_type").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
          .groupBy("plant_type", "id_ons", "ceg", F.upper("usina").startswith("CONJ").alias("is_group"),
                   F.trunc("observed_at_local", "month").alias("month"))
          .agg(F.sum("generation_mw_avg").alias("mwh"))).toPandas()
    df["ceg"] = df.ceg.str.strip()
    return df


def relationship() -> pd.DataFrame:
    rows = (RAW / "ons/manifest_registry.jsonl").read_text(encoding="utf-8").splitlines()
    df = spark.read.parquet(str(RAW / "ons" / json.loads(rows[-1])["source_file"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns]).toPandas()


def write_output(linked: pd.DataFrame) -> None:
    frame = linked.assign(start=linked.start.dt.date, end=linked.end.dt.date)
    column_names = [part.split()[0] for part in SCHEMA_STRUCT.split(", ")]
    rows = [tuple(None if v is pd.NaT or v is pd.NA else to_native(v) for v in r)
              for r in frame[column_names].itertuples(index=False)]
    (spark.createDataFrame(rows, schema=SCHEMA_STRUCT).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(TABLE))


def main() -> None:
    generation = generation_by_month()
    registry = plants.registry(spark.table(SIGA).toPandas(), geo.load_outlines())
    linked = plants.plant_links(generation, relationship()).merge(registry, on="ceg_core", how="left")
    for column in ("has_coordinates", "inside_state"):
        linked[column] = linked[column].eq(True)
    write_output(linked)

    distinct_plants = linked.drop_duplicates("ceg_core")
    print(f"{len(linked)} links, {len(distinct_plants)} plants: {int(distinct_plants.has_coordinates.sum())} with coordinates, "
          f"{int(distinct_plants.inside_state.sum())} inside the declared state")
    outside = distinct_plants[distinct_plants.has_coordinates & ~distinct_plants.inside_state]
    print(outside[["siga_name", "siga_state", "lat", "lon"]].head(15).to_string(index=False))

    months = plants.status_by_month(generation, linked)
    energy = months.groupby(["plant_type", "link_status"]).mwh.sum() / 1e6
    frame = pd.DataFrame({"twh": energy.round(1), "of_type_pct": (100 * energy / energy.groupby(level=0).transform("sum")).round(1)})
    print("\nenergy by link status:")
    print(frame.to_string())
    print("\nlargest distance to the group centre, in km:")
    print(plants.spread_km(linked).describe(percentiles=[0.5, 0.9, 0.99]).round(1).to_string())


if __name__ == "__main__":
    main()
