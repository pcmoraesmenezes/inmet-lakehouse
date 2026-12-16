"""Curtailment silver: one row per plant or group and half hour, with numbers instead of text."""
from pyspark.sql import SparkSession, functions as F

BRONZE = "workspace.bronze.ons_curtailment"
SILVER = "workspace.silver.ons_curtailment"
# The source writes a dash when the row has no CEG of its own.
NO_CEG = "-"
# Each row is half an hour, so the mean power in MW is worth half of it in MWh.
HOURS_PER_ROW = 0.5
TOLERANCE_MW = 0.01

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def as_number(column: str):
    return F.expr(f"try_cast({column} AS double)")


def filled_value(column: str):
    return F.when(F.trim(column) != "", F.trim(column))


def prepare(source_type: str, year: int):
    # The time stays as ONS publishes it, in Brasilia time.
    return spark.table(BRONZE).filter((F.col("source_type") == source_type) & (F.col("year") == year)).select(
        "source_type",
        F.col("din_instante").cast("timestamp").alias("observed_at_local"),
        F.col("id_subsistema").alias("subsystem_id"), F.col("id_estado").alias("state"), F.col("nom_usina").alias("usina"), "id_ons",
        F.when(F.trim("ceg") != NO_CEG, F.col("ceg")).alias("ceg"),
        as_number("val_geracao").alias("generation_mw_avg"),
        as_number("val_geracaolimitada").alias("limit_mw_avg"),
        as_number("val_geracaoreferencia").alias("reference_mw_avg"),
        as_number("val_geracaonaorealizadaapurada").alias("curtailed_mw_avg"),
        filled_value("cod_razaorestricao").alias("razao"),
        filled_value("cod_origemrestricao").alias("origin"),
        F.expr("try_cast(num_minutos_restricao AS int)").alias("restriction_minutes"),
        "year")


def load_station_year(source_type: str, year: int) -> None:
    frame = prepare(source_type, year)
    column_names = ", ".join(f"{name} {dtype}" for name, dtype in frame.dtypes)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER} ({column_names}) USING DELTA PARTITIONED BY (source_type, year)")
    (frame.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"source_type = '{source_type}' AND year = {year}").saveAsTable(SILVER))


def check(source_type: str, year: int) -> bool:
    selection = (F.col("source_type") == source_type) & (F.col("year") == year)

    def filled(column: str):
        return F.count(filled_value(column))

    bronze = spark.table(BRONZE).filter(selection).agg(
        F.count(F.lit(1)), filled("val_geracao"), filled("val_geracaolimitada"),
        filled("val_geracaoreferencia"), filled("val_geracaonaorealizadaapurada")).first()
    table_name = spark.table(SILVER).filter(selection)
    silver = table_name.agg(
        F.count(F.lit(1)), F.count("generation_mw_avg"), F.count("limit_mw_avg"),
        F.count("reference_mw_avg"), F.count("curtailed_mw_avg")).first()
    off_half_hour = table_name.filter(
        F.col("observed_at_local").isNull() | ~F.minute("observed_at_local").isin(0, 30)).count()
    repeated = table_name.groupBy("id_ons", "usina", "ceg", "observed_at_local").count().filter("count > 1").count()
    ok = tuple(bronze) == tuple(silver) and off_half_hour == 0 and repeated == 0
    print(f"{source_type} {year}: {silver[0]} rows, {silver[2]} with a limit, {off_half_hour} off the half hour, "
          f"{repeated} repeated, {'OK' if ok else 'DIVERGE'}")
    return ok


def field_rules() -> None:
    """Measures whether reason and curtailed energy behave as the ONS dictionary describes."""
    limited = F.col("limit_mw_avg").isNotNull()
    computed = F.greatest(F.col("reference_mw_avg") - F.col("generation_mw_avg"), F.lit(0.0))

    def count_if(condition):
        return F.sum(F.when(condition, 1).otherwise(0))

    print("\nrows that depart from the dictionary:")
    (spark.table(SILVER).groupBy("source_type", "year").agg(
        count_if(limited & F.col("razao").isNull()).alias("limit_without_reason"),
        count_if(~limited & F.col("razao").isNotNull()).alias("reason_without_limit"),
        count_if(limited & (F.abs(F.col("curtailed_mw_avg") - computed) > TOLERANCE_MW)).alias("curtailed_differs"),
        count_if(limited & (F.col("reference_mw_avg") < F.col("generation_mw_avg"))).alias("generated_above_reference"))
     .orderBy("source_type", "year").show())


def curtailed_energy() -> None:
    print("curtailed energy in TWh, by reason:")
    (spark.table(SILVER).filter(F.col("limit_mw_avg").isNotNull())
     .groupBy("source_type", "year").pivot("razao")
     .agg(F.round(F.sum("curtailed_mw_avg") * HOURS_PER_ROW / 1e6, 2))
     .orderBy("source_type", "year").show())


def main() -> None:
    parts = sorted((r.source_type, r.year) for r in spark.table(BRONZE).select("source_type", "year").distinct().collect())
    results = []
    for source_type, year in parts:
        load_station_year(source_type, year)
        results.append(check(source_type, year))
    field_rules()
    curtailed_energy()
    if not all(results):
        raise SystemExit("curtailment silver does not match bronze")


if __name__ == "__main__":
    main()
