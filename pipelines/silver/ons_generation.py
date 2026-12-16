"""ONS silver: generation per plant and hour, with numbers instead of text and a missing CEG as null."""
from pyspark.sql import SparkSession, functions as F

BRONZE = "workspace.bronze.ons_generation"
SILVER = "workspace.silver.ons_generation"
# The source writes a dash when the row has no CEG of its own.
NO_CEG = "-"

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def prepare(year: int):
    # The time stays as ONS publishes it, in Brasilia time.
    return spark.table(BRONZE).filter(F.col("year") == year).select(
        F.col("din_instante").cast("timestamp").alias("observed_at_local"),
        F.col("id_subsistema").alias("subsystem_id"), F.col("id_estado").alias("state"), F.col("cod_modalidadeoperacao").alias("dispatch_mode"),
        F.col("nom_tipousina").alias("plant_type"), F.col("nom_tipocombustivel").alias("fuel"),
        F.col("nom_usina").alias("usina"), "id_ons",
        F.when(F.trim("ceg") != NO_CEG, F.col("ceg")).alias("ceg"),
        F.expr("try_cast(val_geracao AS double)").alias("generation_mw_avg"), "year")


def load_year(year: int) -> None:
    writer_spec = prepare(year).write.format("delta")
    if spark.catalog.tableExists(SILVER):
        writer_spec.mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(SILVER)
    else:
        writer_spec.partitionBy("year").saveAsTable(SILVER)


def check_year(year: int) -> bool:
    bronze = spark.table(BRONZE).filter(F.col("year") == year).agg(
        F.count(F.lit(1)).alias("rows"), F.sum((F.trim("ceg") == NO_CEG).cast("int")).alias("without_ceg"),
        F.sum((F.trim(F.coalesce("val_geracao", F.lit(""))) != "").cast("int")).alias("with_generation")).first()
    table_name = spark.table(SILVER).filter(F.col("year") == year)
    silver = table_name.agg(
        F.count(F.lit(1)).alias("rows"), F.sum(F.col("ceg").isNull().cast("int")).alias("without_ceg"),
        F.count("generation_mw_avg").alias("with_generation"), F.count("observed_at_local").alias("with_time")).first()
    repeated = table_name.groupBy("id_ons", "usina", "ceg", "observed_at_local").count().filter("count > 1").count()
    ok = (tuple(bronze) == (silver.rows, silver.without_ceg, silver.with_generation)
          and silver.with_time == silver.rows and repeated == 0)
    print(f"{year}: {silver.rows} rows, {silver.without_ceg} without CEG, {silver.with_generation} with generation, "
          f"{repeated} repeated, {'OK' if ok else 'DIVERGE'}")
    return ok


def clock() -> None:
    # With daylight saving at the source, the centre of January solar generation moves one hour up to 2019 and not in 2020.
    hour = F.hour("observed_at_local")
    print("mean hour of solar generation, January against March:")
    (spark.table(SILVER)
     .filter((F.col("plant_type") == "FOTOVOLTAICA") & F.col("year").between(2018, 2020) & F.month("observed_at_local").isin(1, 3))
     .groupBy("year", F.month("observed_at_local").alias("month"))
     .agg(F.round(F.sum(hour * F.col("generation_mw_avg")) / F.sum("generation_mw_avg"), 2).alias("mean_hour"))
     .orderBy("year", "month").show())


def without_ceg() -> None:
    print("what the rows without CEG are, wind and solar:")
    (spark.table(SILVER).filter(F.col("plant_type").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
     .groupBy("plant_type", F.col("ceg").isNull().alias("without_ceg"), F.upper("usina").startswith("CONJ").alias("is_group"))
     .agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("usina").alias("plants"),
          F.round(F.sum("generation_mw_avg") / 1e6, 1).alias("twh"))
     .orderBy("plant_type", "without_ceg", "is_group").show(truncate=False))


def main() -> None:
    results = []
    for year in sorted(r.year for r in spark.table(BRONZE).select("year").distinct().collect()):
        load_year(year)
        results.append(check_year(year))
    clock()
    without_ceg()
    if not all(results):
        raise SystemExit("ONS silver does not match bronze in some year")


if __name__ == "__main__":
    main()
