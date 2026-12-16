"""Gold: Kimball star of the MG weather, with versioned station, calendar, hour and the fact per station and hour."""
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

from core.dimension import to_native, build_versions
from core.transform import MEASURE_COLUMNS, LOCAL_OFFSET_H, day_period

STATION_YEAR = "workspace.silver.station_year"
MEASUREMENT = "workspace.silver.measurement"
DIM_STATION = "workspace.gold.dim_station"
DIM_DATE = "workspace.gold.dim_date"
DIM_HOUR = "workspace.gold.dim_hour"
FACT = "workspace.gold.fact_measurement_hourly"
# None reloads the fact of every silver year. The dimension is always rebuilt whole: the stable key
# (code and first year) keeps the fact of the years that were not reloaded valid.
YEARS = None
WEEKDAYS = ["segunda-feira", "terca-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sabado", "domingo"]

DIM_STATION_SCHEMA = StructType([
    StructField("station_sk", LongType()), StructField("station_code", StringType()), StructField("name", StringType()),
    StructField("state", StringType()), StructField("region", StringType()), StructField("lat", DoubleType()),
    StructField("lon", DoubleType()), StructField("alt", DoubleType()), StructField("founded_on", DateType()),
    StructField("first_year", IntegerType()), StructField("last_year", IntegerType()), StructField("is_current", BooleanType()),
])
DIM_DATE_SCHEMA = StructType([
    StructField("date_sk", IntegerType()), StructField("date", DateType()), StructField("year", IntegerType()),
    StructField("quarter", IntegerType()), StructField("month", IntegerType()), StructField("day", IntegerType()),
    StructField("day_of_week", StringType()), StructField("is_weekend", BooleanType()),
])
DIM_HOUR_SCHEMA = StructType([
    StructField("hour_utc", IntegerType()), StructField("hour_local", IntegerType()), StructField("period", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# date_sk and hour_utc come from the timestamp: with another session time zone the date would change.
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def write_dimension(frame: pd.DataFrame, table_schema: StructType, table_name: str) -> None:
    rows = [tuple(to_native(v) for v in r) for r in frame[[c.name for c in table_schema]].itertuples(index=False)]
    (spark.createDataFrame(rows, schema=table_schema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(table_name))


def build_dim_station() -> pd.DataFrame:
    stations = spark.table(STATION_YEAR).filter("in_state").toPandas()
    dimension_table = build_versions(stations)
    for station_code, years in stations.groupby("station_code").year:
        windows = dimension_table[dimension_table.station_code == station_code]
        covered = {a for j in windows.itertuples() for a in range(j.first_year, j.last_year + 1)}
        if not set(years) <= covered:
            raise ValueError(f"{station_code}: the versions do not cover every year of the station")
    return dimension_table


def build_dim_date() -> pd.DataFrame:
    first_value, latest = spark.table(MEASUREMENT).agg(F.min("year"), F.max("year")).first()
    days = pd.date_range(date(first_value, 1, 1), date(latest, 12, 31)).date
    return pd.DataFrame({
        "date_sk": [d.year * 10000 + d.month * 100 + d.day for d in days], "date": days,
        "year": [d.year for d in days], "quarter": [(d.month - 1) // 3 + 1 for d in days],
        "month": [d.month for d in days], "day": [d.day for d in days],
        "day_of_week": [WEEKDAYS[d.weekday()] for d in days], "is_weekend": [d.weekday() >= 5 for d in days],
    })


def build_dim_hour() -> pd.DataFrame:
    hours = range(24)
    return pd.DataFrame({"hour_utc": hours, "hour_local": [(h + LOCAL_OFFSET_H) % 24 for h in hours],
                         "period": [day_period(h) for h in hours]})


def create_fact_table() -> None:
    measures = ", ".join(f"{c} DOUBLE" for c in MEASURE_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FACT} (station_sk BIGINT, date_sk INT, hour_utc INT, "
              f"observed_at_utc TIMESTAMP, {measures}, year INT) USING DELTA")


def valid_station_years():
    return spark.table(STATION_YEAR).filter("in_state").select("station_code", "year")


def load_fact(year: int) -> None:
    silver = (spark.table(MEASUREMENT).filter(F.col("year") == year)
              .join(valid_station_years(), ["station_code", "year"], "left_semi").alias("s"))
    dimension_table = F.broadcast(spark.table(DIM_STATION).select("station_sk", "station_code", "first_year", "last_year")).alias("d")
    join_on = (F.col("s.station_code") == F.col("d.station_code")) & F.col("s.year").between(F.col("d.first_year"), F.col("d.last_year"))
    fact = silver.join(dimension_table, join_on).select(
        F.col("d.station_sk").alias("station_sk"),
        F.date_format("s.observed_at_utc", "yyyyMMdd").cast("int").alias("date_sk"),
        F.hour("s.observed_at_utc").alias("hour_utc"),
        F.col("s.observed_at_utc").alias("observed_at_utc"),
        *[F.col(f"s.{c}") for c in MEASURE_COLUMNS],
        F.col("s.year").alias("year"),
    )
    (fact.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(FACT))


def check_year(year: int) -> bool:
    silver = spark.table(MEASUREMENT).filter(F.col("year") == year).join(valid_station_years(), ["station_code", "year"], "left_semi")
    fact = spark.table(FACT).filter(F.col("year") == year)
    in_silver, fact_count = silver.count(), fact.count()
    duplicated = fact.groupBy("station_sk", "observed_at_utc").count().filter("count > 1").count()
    without_date = fact.join(spark.table(DIM_DATE), "date_sk", "left_anti").count()
    without_hour = fact.join(spark.table(DIM_HOUR), "hour_utc", "left_anti").count()
    counting = [F.count(c).alias(c) for c in MEASURE_COLUMNS]
    measures_match = silver.agg(*counting).first() == fact.agg(*counting).first()
    ok = in_silver == fact_count and duplicated == 0 and without_date == 0 and without_hour == 0 and measures_match
    print(f"{year}: silver of valid stations {in_silver}, fact {fact_count}, duplicated {duplicated}, without date {without_date}, "
          f"without hour {without_hour}, measure counts {'OK' if measures_match else 'DIFFERENT'}")
    return ok


def orphan_years() -> list[int]:
    """Fact years with a row that no dimension version covers."""
    dim = spark.table(DIM_STATION).select("station_sk", "first_year", "last_year").alias("d")
    fact = spark.table(FACT).select("station_sk", "year").distinct().alias("f")
    covers = (F.col("f.station_sk") == F.col("d.station_sk")) & F.col("f.year").between(F.col("d.first_year"), F.col("d.last_year"))
    return sorted(r.year for r in fact.join(dim, covers, "left_anti").select("year").distinct().collect())


def write_dimensions() -> None:
    dim_station = build_dim_station()
    write_dimension(dim_station, DIM_STATION_SCHEMA, DIM_STATION)
    write_dimension(build_dim_date(), DIM_DATE_SCHEMA, DIM_DATE)
    write_dimension(build_dim_hour(), DIM_HOUR_SCHEMA, DIM_HOUR)
    versioned = dim_station.groupby("station_code").size()
    print(f"dim_station: {len(dim_station)} rows, {dim_station.station_code.nunique()} stations, "
          f"{int((versioned > 1).sum())} with more than one version")
    print(f"dim_date: {spark.table(DIM_DATE).count()} days | dim_hour: {spark.table(DIM_HOUR).count()} hours")


def main() -> None:
    write_dimensions()
    create_fact_table()
    years = YEARS or sorted(r.year for r in spark.table(MEASUREMENT).select("year").distinct().collect())
    results = []
    for year in years:
        load_fact(year)
        results.append(check_year(year))
    print(f"\ngold.fact_measurement_hourly: {spark.table(FACT).count()} rows")
    if not all(results):
        raise SystemExit("gold does not match silver in some year")


if __name__ == "__main__":
    main()
