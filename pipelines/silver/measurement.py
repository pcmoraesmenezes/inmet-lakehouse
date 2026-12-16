"""Silver: types and conforms bronze into station_year and measurement, counting everything it drops."""
import sys
from datetime import date, datetime
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType,
                               StructField, StructType)

from core import geo
from core.source_files import CODE_AND_NAME_IN_FILE
from core.quality import MAX_QUARANTINE_FRACTION, RULES
from core.transform import MEASURE_COLUMNS, FOUNDING_FORMATS, pick_format

BRONZE = "workspace.bronze.inmet_lines"
STATION = "workspace.silver.station_year"
MEASUREMENT = "workspace.silver.measurement"
QUARANTINE = "workspace.silver.quarantine"
# Largest radiation that reaches the top of the atmosphere in one hour: 1361 W/m2 for 3600 s. Above it only the measure
# is nulled, and the rest of the row goes on.
RADIATION_LIMIT_KJ_M2 = 5000
# None reprocesses every bronze year; on a redelivery, only the delivered year.
YEARS = None
DATA_LINE = F.col("c00").rlike(r"^\d{4}[-/]\d{2}[-/]\d{2}$")
STATION_SCHEMA = StructType([
    StructField("station_code", StringType()), StructField("name", StringType()), StructField("state", StringType()),
    StructField("region", StringType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("alt", DoubleType()), StructField("founded_on", DateType()), StructField("in_state", BooleanType()),
    StructField("year", IntegerType()), StructField("source_file", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# The file time is UTC: with another session time zone the stored timestamp would shift.
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def as_number(column: str) -> str:
    return f"try_cast(nullif(nullif(regexp_replace({column}, ',', '.'), '-9999'), '') AS double)"


def has_no_measure(column: str):
    return F.coalesce(F.col(column), F.lit("")).isin("", "-9999")


def founding_date(text: str | None) -> date | None:
    try:
        return datetime.strptime(text, pick_format(text, FOUNDING_FORMATS)).date()
    except (TypeError, ValueError):
        return None


def to_native(value):
    value = value.item() if hasattr(value, "item") else value
    return None if value is None or (isinstance(value, float) and value != value) else value


def station_year_frame() -> pd.DataFrame:
    def from_header(prefix: str, name: str):
        return F.max(F.when(F.col("c00").startswith(prefix), F.col("c01"))).alias(name)

    df = (spark.table(BRONZE).filter(~DATA_LINE).groupBy("source_file", "year")
          .agg(from_header("REGI", "region"), from_header("UF", "state"), from_header("LATITUDE", "lat"),
               from_header("LONGITUDE", "lon"), from_header("ALTITUDE", "alt"),
               from_header("DATA DE FUNDA", "founded_text"))
          .toPandas())
    for column in ("lat", "lon", "alt"):
        df[column] = pd.to_numeric(df[column].str.replace(",", "."), errors="coerce")
    outlines = geo.load_outlines()
    df["founded_on"] = df.founded_text.map(founding_date)
    df["in_state"] = [bool(pd.notna(la) and pd.notna(lo) and state in outlines and geo.is_in_state(lo, la, outlines[state]))
                   for la, lo, state in zip(df.lat, df.lon, df.state)]
    df = df.join(df.source_file.str.extract(CODE_AND_NAME_IN_FILE))
    return df[["station_code", "name", "state", "region", "lat", "lon", "alt", "founded_on", "in_state", "year", "source_file"]]


def write_stations() -> None:
    rows = [tuple(to_native(v) for v in r) for r in station_year_frame().itertuples(index=False)]
    (spark.createDataFrame(rows, schema=STATION_SCHEMA).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(STATION))


def check_stations() -> bool:
    table_name = spark.table(STATION)
    source_files = spark.table(BRONZE).select("source_file").distinct().count()
    n, without_founding = table_name.count(), table_name.filter(F.col("founded_on").isNull()).count()
    outside = table_name.filter(~F.col("in_state")).select("station_code", "name", "state", "year", "lat", "lon").orderBy("station_code", "year")
    ok = n == source_files and without_founding == 0
    print(f"station_year: {n} rows for {source_files} files, {without_founding} without a founding date, "
          f"{outside.count()} rows with in_state false, {'OK' if ok else 'DIFFERENT'}")
    outside.show(50, truncate=False)
    return ok


def create_measurement_table() -> None:
    measures = ", ".join(f"{c} DOUBLE" for c in MEASURE_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {MEASUREMENT} "
              f"(station_code STRING, observed_at_utc TIMESTAMP, {measures}, source_file STRING, year INT) USING DELTA")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {QUARANTINE} "
              f"(station_code STRING, observed_at_utc TIMESTAMP, {measures}, source_file STRING, year INT, reasons STRING) USING DELTA")
    existing = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {MEASUREMENT}").collect()}
    for name, rule in RULES.items():
        if f"delta.constraints.{name}".lower() not in existing:
            spark.sql(f"ALTER TABLE {MEASUREMENT} ADD CONSTRAINT {name} CHECK ({rule})")


def prepare(year: int):
    moment = F.coalesce(
        F.expr("try_to_timestamp(concat(c00, ' ', c01), 'yyyy-MM-dd HH:mm')"),
        F.expr("try_to_timestamp(concat(c00, ' ', substring(c01, 1, 4)), 'yyyy/MM/dd HHmm')"),
    )
    measures = [F.expr(as_number(f"c{i:02d}")).alias(name) for i, name in zip(range(2, 19), MEASURE_COLUMNS)]
    return (spark.table(BRONZE).filter((F.col("year") == year) & DATA_LINE)
            .select(F.regexp_extract("source_file", r"^INMET_[A-Z]+_[A-Z]{2}_([A-Z]\d+)_", 1).alias("station_code"), moment.alias("observed_at_utc"),
                    *measures, "source_file", "year"))


def with_reasons(df):
    """Adds to `reasons` the name of each rule the row breaks, empty when it passes."""
    same_row = Window.partitionBy("station_code", "observed_at_utc", *MEASURE_COLUMNS).orderBy("source_file")
    same_hour = Window.partitionBy("station_code", "observed_at_utc")
    flagged = (df.withColumn("is_copy", F.row_number().over(same_row) > 1)
               # An identical copy leaves alone; an hour with different values leaves whole, as there is no way to choose.
               .withColumn("is_conflict", F.sum(F.when(~F.col("is_copy"), 1).otherwise(0)).over(same_hour) > 1))
    faults_found = [F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()]
    faults_found += [F.when(F.col("is_copy"), F.lit("repeated_row")), F.when(F.col("is_conflict"), F.lit("conflicting_hour"))]
    return flagged.withColumn("reasons", F.concat_ws(",", *faults_found)).drop("is_copy", "is_conflict")


def write_year(df, table_name: str, year: int) -> None:
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(table_name)


def load_year(year: int) -> int:
    prepared = prepare(year)
    without_date = prepared.filter(F.col("observed_at_utc").isNull()).count()
    if without_date:
        raise ValueError(f"{year}: {without_date} rows without a readable date and time")
    nulled = prepared.filter(F.col("radiation_kj_m2") > RADIATION_LIMIT_KJ_M2).count()
    cleaned = prepared.withColumn(
        "radiation_kj_m2", F.when(F.col("radiation_kj_m2") > RADIATION_LIMIT_KJ_M2, F.lit(None)).otherwise(F.col("radiation_kj_m2")))
    any_measure = reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in MEASURE_COLUMNS])
    flagged = with_reasons(cleaned.filter(any_measure))
    rejected = flagged.filter(F.col("reasons") != "")
    write_year(rejected, QUARANTINE, year)
    in_quarantine, total = spark.table(QUARANTINE).filter(F.col("year") == year).count(), flagged.count()
    if in_quarantine > MAX_QUARANTINE_FRACTION * total:
        raise ValueError(f"{year}: {in_quarantine} of {total} rows rejected, year not published; see {QUARANTINE}")
    write_year(flagged.filter(F.col("reasons") == "").drop("reasons"), MEASUREMENT, year)
    return nulled


def check_year(year: int, nulled: int) -> bool:
    bronze = spark.table(BRONZE).filter((F.col("year") == year) & DATA_LINE)
    silver = spark.table(MEASUREMENT).filter(F.col("year") == year)
    quarantine = spark.table(QUARANTINE).filter(F.col("year") == year)
    in_bronze, in_silver, in_quarantine = bronze.count(), silver.count(), quarantine.count()
    without_measures = in_bronze - in_silver - in_quarantine
    duplicated = silver.groupBy("station_code", "observed_at_utc").count().filter("count > 1").count()
    missing = bronze.agg(*[F.sum(F.when(has_no_measure(f"c{i:02d}"), 1).otherwise(0)).alias(name)
                            for i, name in zip(range(2, 19), MEASURE_COLUMNS)]).first()
    nulls = silver.unionByName(quarantine.drop("reasons")).agg(*[F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias(name)
                        for name in MEASURE_COLUMNS]).first()
    # A row without a measure has every measure missing, so each measure (except radiation, which also nulls the excess) closes the count.
    balanced = all(missing[n] == nulls[n] + without_measures for n in MEASURE_COLUMNS if n != "radiation_kj_m2")
    ok = balanced and duplicated == 0
    print(f"{year}: bronze {in_bronze}, silver {in_silver}, without measure {without_measures}, quarantine {in_quarantine}, "
          f"radiation nulled {nulled}, duplicated {duplicated}, measure counts {'OK' if balanced else 'DIFFERENT'}")
    return ok


def main() -> None:
    write_stations()
    results = [check_stations()]
    create_measurement_table()
    for year in YEARS or sorted(r.year for r in spark.table(BRONZE).select("year").distinct().collect()):
        results.append(check_year(year, load_year(year)))
    print(f"\nsilver.measurement: {spark.table(MEASUREMENT).count()} rows")
    if not all(results):
        raise SystemExit("silver does not match bronze at some point")


if __name__ == "__main__":
    main()
