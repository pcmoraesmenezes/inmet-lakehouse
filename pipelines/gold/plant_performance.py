"""Performance gold: generation, station weather and curtailment, one row per plant or group and hour."""
from pyspark.sql import SparkSession, functions as F

GENERATION = "workspace.silver.ons_generation"
CURTAILMENT = "workspace.silver.ons_curtailment"
JOIN_TABLE = "workspace.silver.ons_nearest_station"
MEASUREMENT = "workspace.silver.measurement"
GOLD = "workspace.gold.plant_performance"
# ONS publishes in Brasilia time and follows daylight saving.
TIMEZONE = "America/Sao_Paulo"
# INMET stamps the end of the measured hour and ONS the beginning.
HOURS_TO_INMET_STAMP = 1
TYPE_OF_SOURCE = {"wind": "EOLIELÉTRICA", "solar": "FOTOVOLTAICA"}
KEY = ["plant_type", "unit", "observed_at_local"]
# ONS changed the code of these groups, and generation and curtailment did not change in the same months.
CURRENT_CODE = {"BACLAX": "CJU_BACLA", "BACLA2X": "CJU_BACLA2", "BA4ECLA": "CJU_BA4ECLA"}

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def unit():
    return F.when(F.col("ceg").isNotNull(), F.trim("ceg")).otherwise(F.upper(F.trim("id_ons")))


def generation_by_hour():
    # A row without CEG that is not a group adds plants without saying which, and has no location.
    with_location = F.col("ceg").isNotNull() | F.upper("usina").startswith("CONJ")
    return (spark.table(GENERATION).filter(F.col("plant_type").isin(*TYPE_OF_SOURCE.values()) & with_location)
            .groupBy("plant_type", unit().alias("unit"), "observed_at_local", "year")
            .agg(F.sum("generation_mw_avg").alias("generation_mw_avg"), F.max("state").alias("state"),
                 F.max("usina").alias("name")))


def curtailment_by_hour():
    map_spec = F.create_map(*[F.lit(v) for par in TYPE_OF_SOURCE.items() for v in par])
    curtailed = F.coalesce("curtailed_mw_avg", F.lit(0.0))
    return (spark.table(CURTAILMENT)
            .withColumn("unit", unit())
            .replace(CURRENT_CODE, subset=["unit"])
            .groupBy(map_spec[F.col("source_type")].alias("plant_type"), "unit",
                     F.date_trunc("hour", "observed_at_local").alias("observed_at_local"))
            .agg(F.count("limit_mw_avg").alias("half_hours_with_limit"),
                 F.avg("generation_mw_avg").alias("generation_in_curtailment_mw_avg"),
                 F.avg("reference_mw_avg").alias("reference_mw_avg"),
                 F.avg(curtailed).alias("curtailed_mw_avg_value"),
                 # The reason of the half hour that lost most; a row without a reason does not compete.
                 F.max_by("razao", F.when(F.col("razao").isNotNull(), curtailed)).alias("razao")))


def weather(hours: int):
    return spark.table(MEASUREMENT).select(
        F.col("station_code").alias("station"),
        (F.col("observed_at_utc") - F.expr(f"INTERVAL {hours} HOURS")).alias("observed_at_utc"),
        "wind_speed_ms", "radiation_kj_m2")


def with_station():
    return (generation_by_hour()
            .withColumn("observed_at_utc", F.to_utc_timestamp("observed_at_local", TIMEZONE))
            .join(spark.table(JOIN_TABLE).select("plant_type", "unit", "year", "station", "km"), ["plant_type", "unit", "year"], "left")
            # The station was chosen by the source code, so the swap comes after this join.
            .replace(CURRENT_CODE, subset=["unit"]))


def build_query():
    # Without a curtailment row the columns stay null: it is unknown, not zero.
    return (with_station()
            .join(weather(HOURS_TO_INMET_STAMP), ["station", "observed_at_utc"], "left")
            .join(curtailment_by_hour().drop("generation_in_curtailment_mw_avg"), KEY, "left"))


def check() -> bool:
    gold = spark.table(GOLD)
    expected, written = generation_by_hour().count(), gold.count()
    repeated = gold.groupBy(*KEY).count().filter("count > 1").count()
    print(f"{GOLD}: {written} rows, {expected} generation hours, {repeated} repeated")

    print("\ncurtailment without a matching generation hour, and how much the rest agrees:")
    (curtailment_by_hour().join(gold.select(*KEY, "generation_mw_avg"), KEY, "left")
     .groupBy("plant_type", F.year("observed_at_local").alias("year")).agg(
         F.count(F.lit(1)).alias("hours_in_curtailment"),
         F.sum(F.col("generation_mw_avg").isNull().cast("int")).alias("without_generation"),
         F.round(100 * F.avg((F.abs(F.col("generation_mw_avg") - F.col("generation_in_curtailment_mw_avg")) <= 0.01).cast("int")), 1)
         .alias("generation_equal_pct"))
     .orderBy("plant_type", "year").show())
    return written == expected and repeated == 0


def summary() -> None:
    known = F.col("half_hours_with_limit").isNotNull()
    generated_with_curtailment = F.sum(F.when(known, F.col("generation_mw_avg")))
    curtailed = F.sum("curtailed_mw_avg_value")
    print("energy per year, with curtailment only where it is known:")
    (spark.table(GOLD).groupBy("plant_type", "year").agg(
        F.round(F.sum("generation_mw_avg") / 1e6, 1).alias("generated_twh"),
        F.round(curtailed / 1e6, 2).alias("curtailed_twh"),
        F.round(100 * curtailed / (curtailed + generated_with_curtailment), 1).alias("curtailed_pct"),
        F.round(100 * F.avg(known.cast("int")), 1).alias("hours_with_curtailment_pct"),
        F.round(100 * F.avg((F.col("wind_speed_ms").isNotNull() | F.col("radiation_kj_m2").isNotNull()).cast("int")), 1)
        .alias("hours_with_weather_pct"))
     .orderBy("plant_type", "year").show(40))


def alignment() -> None:
    """Correlation between generation and weather, per plant, for each shift of the INMET hour."""
    base = with_station().filter(F.col("station").isNotNull())
    for hours in (0, 1, 2):
        pairs = base.join(weather(hours), ["station", "observed_at_utc"])
        for plant_type, measure in (("FOTOVOLTAICA", "radiation_kj_m2"), ("EOLIELÉTRICA", "wind_speed_ms")):
            r = (pairs.filter((F.col("plant_type") == plant_type) & F.col(measure).isNotNull())
                 .groupBy("unit").agg(F.corr("generation_mw_avg", measure).alias("r"),
                                         F.sum("generation_mw_avg").alias("mwh"))
                 .filter(F.col("r").isNotNull())
                 .agg((F.sum(F.col("r") * F.col("mwh")) / F.sum("mwh")).alias("r")).first().r)
            print(f"{plant_type}, INMET {hours} h after ONS: correlation {r:.3f}" if r is not None else f"{plant_type}: no pairs")


def main() -> None:
    build_query().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").saveAsTable(GOLD)
    ok = check()
    summary()
    alignment()
    if not ok:
        raise SystemExit("performance gold does not match generation")


if __name__ == "__main__":
    main()
