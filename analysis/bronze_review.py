"""Bronze analysis: five steps, each with one question, one figure and one sentence that answers it."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] if "__file__" in globals() else Path.cwd().parent
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from analysis import figures

TABLE = "workspace.bronze.inmet_lines"
OUTPUT = Path("/Volumes/workspace/inmet/raw/analise")
DATA_LINE = F.col("c00").rlike(r"^\d{4}[-/]\d{2}[-/]\d{2}$")
UTC_TIME = F.regexp_extract("c01", r"(\d{2})", 1).cast("int")

spark = SparkSession.builder.getOrCreate()


def as_number(column: str) -> str:
    return f"try_cast(nullif(nullif(regexp_replace({column}, ',', '.'), '-9999'), '') AS double)"


def data_rows() -> "pyspark.sql.DataFrame":
    return spark.table(TABLE).filter((F.col("state") == "MG") & DATA_LINE)


def stations() -> pd.DataFrame:
    def from_header(prefix: str, name: str):
        return F.max(F.when(F.col("c00").startswith(prefix), F.col("c01"))).alias(name)

    df = (spark.table(TABLE).filter((F.col("state") == "MG") & ~DATA_LINE).groupBy("source_file", "year")
          .agg(from_header("LATITUDE", "lat"), from_header("LONGITUDE", "lon"), from_header("ALTITUDE", "alt"))
          .toPandas())
    for column in ("lat", "lon", "alt"):
        df[column] = pd.to_numeric(df[column].str.replace(",", "."), errors="coerce")
    return df.join(df.source_file.str.extract(figures.CODE_AND_NAME_IN_FILE))


def missing() -> pd.DataFrame:
    base = data_rows().withColumn("hour", UTC_TIME)
    by_day = F.col("hour").between(*figures.DAY_HOURS_UTC)
    by_night = (F.col("hour") >= figures.NIGHT_HOURS_UTC[0]) | (F.col("hour") <= figures.NIGHT_HOURS_UTC[1])

    def has_no_measure(column: str):
        return F.coalesce(F.col(column), F.lit("")).isin("", "-9999")

    def account(condition, name: str):
        return F.sum(F.when(condition, 1).otherwise(0)).alias(name)

    expressions = [F.count(F.lit(1)).alias("rows"), account(by_day, "day"), account(by_night, "night"),
                  account(by_day & has_no_measure("c06"), "day_radiation"), account(by_night & has_no_measure("c06"), "night_radiation")]
    expressions += [account(has_no_measure(c), c) for c in figures.MEASURES]
    rows = []
    for r in base.groupBy("year").agg(*expressions).toPandas().to_dict("records"):
        for c in figures.MEASURES:
            if c == "c06":
                rows.append(dict(year=r["year"], variable="c06", rows=r["day"], missing=r["day_radiation"]))
                rows.append(dict(year=r["year"], variable="c06n", rows=r["night"], missing=r["night_radiation"]))
            else:
                rows.append(dict(year=r["year"], variable=c, rows=r["rows"], missing=r[c]))
    return pd.DataFrame(rows)


def bands() -> pd.DataFrame:
    expressions = []
    for c in figures.MEASURES:
        n = as_number(c)
        expressions += [F.expr(f"min({n})").alias(f"{c}_min"), F.expr(f"max({n})").alias(f"{c}_max"),
                       F.expr(f"percentile_approx({n}, array(0.01, 0.5, 0.99))").alias(f"{c}_q")]
    rows = []
    for r in data_rows().groupBy("year").agg(*expressions).toPandas().to_dict("records"):
        for c in figures.MEASURES:
            q = r[f"{c}_q"]
            p01, median_value, p99 = (q[0], q[1], q[2]) if q is not None and len(q) == 3 else (float("nan"),) * 3
            rows.append(dict(year=r["year"], variable=c, minimum=r[f"{c}_min"], p01=p01, median_value=median_value,
                               p99=p99, maximum=r[f"{c}_max"]))
    return pd.DataFrame(rows)


def temperature(station_frame: pd.DataFrame) -> pd.DataFrame:
    n = as_number("c07")
    df = (data_rows().filter(F.col("year") == int(station_frame.year.max())).groupBy("source_file", "year")
          .agg(F.expr(f"avg({n})").alias("mean_temperature"), F.expr(f"count({n}) / count(1)").alias("coverage"))
          .toPandas())
    return df.merge(station_frame[["source_file", "station_code", "alt"]], on="source_file")


def profile(station_frame: pd.DataFrame) -> None:
    total = spark.table(TABLE).filter(F.col("state") == "MG").count()
    print(f"bronze: {figures.thousands(total)} rows, {station_frame.source_file.nunique()} station-year files, "
          f"{station_frame.station_code.nunique()} stations, {int(station_frame.year.min())} to {int(station_frame.year.max())}")


def main(steps: list[int]) -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    station_frame = stations()
    profile(station_frame)

    def source_file(name: str) -> str:
        return str(OUTPUT / name)

    if 1 in steps:
        print("1.", figures.figure_positions(station_frame, source_file("1_posicoes.png")))
    if 2 in steps:
        print("2.", figures.figure_displacements(station_frame, source_file("2_deslocamentos.png")))
    if 3 in steps:
        frame = missing()
        print("expected, % of cells without a measure in the 16 measures other than radiation:", figures.expected_missing(frame))
        print("3.", figures.figure_missing(frame, source_file("3_ausentes.png")))
    if 4 in steps:
        print("4.", figures.figure_typical_values(bands(), source_file("4_valores_tipicos.png")))
    if 5 in steps:
        print("5.", figures.figure_altitude_temperature(temperature(station_frame), source_file("5_altitude_temperatura.png")))


if __name__ == "__main__":
    chosen = [int(a) for a in sys.argv[1:] if a.isdigit() and 1 <= int(a) <= 5]
    main(chosen or [1, 2, 3, 4, 5])
