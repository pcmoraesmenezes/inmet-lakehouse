"""Feature table to forecast the generation of each plant or group one day ahead."""
from pyspark.sql import SparkSession, Window, functions as F

GOLD = "workspace.gold.plant_performance"
FEATURES = "workspace.gold.forecast_features"
FIRST_YEAR_OF_SOURCE = 2022
HOUR = 3600
UNIT = ["plant_type", "unit"]

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def instant():
    return F.unix_timestamp("observed_at_utc")


def lag(column: str, hours: int):
    # Window by time and not by row: a missing hour stays empty instead of pulling the previous one.
    window = Window.partitionBy(*UNIT).orderBy(instant()).rangeBetween(-hours * HOUR, -hours * HOUR)
    return F.max(column).over(window)


def build_query():
    # Nothing younger than 24 hours goes in: the forecast is made at the end of the day before.
    same_hour = (Window.partitionBy(*UNIT, F.hour("observed_at_utc")).orderBy(instant())
                  .rangeBetween(-7 * 24 * HOUR, -24 * HOUR))
    return (spark.table(GOLD).filter(F.col("year") >= FIRST_YEAR_OF_SOURCE - 1).select(
        *UNIT, "observed_at_utc", "year",
        F.col("generation_mw_avg").alias("target"),
        F.col("half_hours_with_limit").alias("limit_at_target"),
        F.hour("observed_at_local").alias("hour"),
        F.month("observed_at_local").alias("month"),
        lag("generation_mw_avg", 24).alias("generation_24h"),
        lag("generation_mw_avg", 48).alias("generation_48h"),
        lag("generation_mw_avg", 168).alias("generation_168h"),
        F.avg("generation_mw_avg").over(same_hour).alias("mean_7_days"),
        lag("half_hours_with_limit", 24).alias("limit_24h"),
        lag("wind_speed_ms", 24).alias("wind_24h"),
        lag("radiation_kj_m2", 24).alias("radiation_24h"))
        .filter((F.col("year") >= FIRST_YEAR_OF_SOURCE) & F.col("target").isNotNull()))


def main() -> None:
    build_query().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").saveAsTable(FEATURES)
    (spark.table(FEATURES).groupBy("plant_type", "year").agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("unit").alias("units"),
        F.count("generation_24h").alias("with_yesterday"),
        F.count("wind_24h").alias("with_wind"),
        F.count("radiation_24h").alias("with_radiation"))
     .orderBy("plant_type", "year").show())


if __name__ == "__main__":
    main()
