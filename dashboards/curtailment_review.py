"""Tables of the dashboard steps: where and at which hour of the day generation was lost."""
from pyspark.sql import SparkSession, functions as F

GOLD = "workspace.gold.plant_performance"
# First year with published curtailment for wind and for solar.
YEAR = 2024

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def step(frame, column: str):
    curtailed = F.sum("curtailed_mw_avg_value")
    return (frame.groupBy("plant_type", column).agg(
        F.round(100 * curtailed / (curtailed + F.sum("generation_mw_avg")), 1).alias("per_100"),
        F.round(curtailed / 1e6, 2).alias("twh"),
        F.countDistinct("unit").alias("plants_or_groups"))
        .orderBy("plant_type", column))


def main() -> None:
    # Only the hours in which curtailment is known enter the possible total.
    frame = spark.table(GOLD).filter((F.col("year") == YEAR) & F.col("curtailed_mw_avg_value").isNotNull())
    step(frame, "state").show(60)
    step(frame.withColumn("hour", F.hour("observed_at_local")), "hour").show(60)


if __name__ == "__main__":
    main()
