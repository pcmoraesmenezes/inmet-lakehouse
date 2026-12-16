"""Measures how far from wind and solar generation there is a station with data and writes the join with the chosen limit."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from core import proximity
from core.dimension import to_native

GENERATION = "workspace.silver.ons_generation"
LINK_TABLE = "workspace.silver.ons_plant_location"
MEASUREMENT = "workspace.silver.measurement"
STATION = "workspace.silver.station_year"
KM_LIMITS = [10, 25, 50, 75, 100, 150, 200]
# Day with data: 18 hours of wind, or 10 hours with positive radiation. The same cuts as the dashboard maps.
MEASURE_OF_TYPE = {"EOLIELÉTRICA": "wind_days", "FOTOVOLTAICA": "sun_days"}
MIN_DAYS = [330, 183]
# Limit and requirement of the stored join.
KM_LIMIT = 100
JOIN_DAYS = 183
TABLE = "workspace.silver.ons_nearest_station"

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def generation_by_year() -> pd.DataFrame:
    is_group = F.upper("usina").startswith("CONJ")
    unit = F.when(F.col("ceg").isNotNull(), F.trim("ceg")).when(is_group, F.upper(F.trim("id_ons")))
    return (spark.table(GENERATION).filter(F.col("plant_type").isin(*MEASURE_OF_TYPE))
            .groupBy("plant_type", unit.alias("unit"), "year").agg(F.sum("generation_mw_avg").alias("mwh"))
            .filter(F.col("unit").isNotNull() & F.col("mwh").isNotNull())).toPandas()


def link() -> pd.DataFrame:
    df = spark.table(LINK_TABLE).select("unit", "start", "end", "lat", "lon", "has_coordinates").toPandas()
    return df.assign(start=pd.to_datetime(df.start), end=pd.to_datetime(df.end))


def stations() -> pd.DataFrame:
    days = (spark.table(MEASUREMENT).groupBy("station_code", "year", F.to_date("observed_at_utc").alias("day"))
            .agg(F.count("wind_speed_ms").alias("vento"), F.sum((F.col("radiation_kj_m2") > 0).cast("int")).alias("sol"))
            .groupBy("station_code", "year").agg(F.sum((F.col("vento") >= 18).cast("int")).alias("wind_days"),
                                       F.sum((F.col("sol") >= 10).cast("int")).alias("sun_days")))
    locations = spark.table(STATION).filter("in_state").select("station_code", "year", "lat", "lon")
    return days.join(locations, ["station_code", "year"]).toPandas()


def write_output(table_name: pd.DataFrame) -> None:
    rows = [tuple(None if pd.isna(v) else to_native(v) for v in r) for r in table_name.itertuples(index=False)]
    table_schema = "plant_type string, unit string, year int, station string, km double"
    (spark.createDataFrame(rows, schema=table_schema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(TABLE))


def main() -> None:
    points = proximity.points_by_year(generation_by_year(), link())
    all_rows = stations()
    without_location = points[points.lat.isna()].mwh.sum() / points.mwh.sum()
    print(f"linkable energy without coordinates in the year: {100 * without_location:.1f}%")
    for minimum in MIN_DAYS:
        measures = pd.concat([proximity.nearest(points[points.plant_type == plant_type], all_rows[all_rows[measure] >= minimum])
                             for plant_type, measure in MEASURE_OF_TYPE.items()], ignore_index=True)
        if minimum == JOIN_DAYS:
            table_name = proximity.limit_join(measures, KM_LIMIT)
            write_output(table_name)
            print(f"\n{TABLE}: {len(table_name)} rows, {int(table_name.station.notna().sum())} with a station within {KM_LIMIT} km")
        print(f"\nstation with at least {minimum} days of data in the year")
        print("share of energy with a station within:")
        print(proximity.coverage(measures, KM_LIMITS).to_string())
        with_km = measures.dropna(subset=["km"]).sort_values("km")
        for plant_type, group_rows in with_km.groupby("plant_type"):
            cumulative = group_rows.mwh.cumsum() / group_rows.mwh.sum()
            cutoffs = {f"{int(q * 100)}%": round(float(group_rows.km[cumulative >= q].iloc[0]), 1) for q in (0.25, 0.5, 0.75, 0.9)}
            print(f"{plant_type}: distance that covers each share of the energy, in km: {cutoffs}")


if __name__ == "__main__":
    main()
