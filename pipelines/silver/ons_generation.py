"""ONS silver: generation per plant and hour, with numbers instead of text and a missing CEG as null."""
from pyspark.sql import SparkSession, functions as F

BRONZE = "workspace.bronze.ons_generation"
PRATA = "workspace.silver.ons_generation"
# The source writes a dash when the row has no CEG of its own.
SEM_CEG = "-"

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def preparar(year: int):
    # The time stays as ONS publishes it, in Brasilia time.
    return spark.table(BRONZE).filter(F.col("year") == year).select(
        F.col("din_instante").cast("timestamp").alias("observed_at_local"),
        F.col("id_subsistema").alias("subsystem_id"), F.col("id_estado").alias("state"), F.col("cod_modalidadeoperacao").alias("dispatch_mode"),
        F.col("nom_tipousina").alias("tipo"), F.col("nom_tipocombustivel").alias("fuel"),
        F.col("nom_usina").alias("usina"), "id_ons",
        F.when(F.trim("ceg") != SEM_CEG, F.col("ceg")).alias("ceg"),
        F.expr("try_cast(val_geracao AS double)").alias("generation_mw_avg"), "year")


def load_year(year: int) -> None:
    escrita = preparar(year).write.format("delta")
    if spark.catalog.tableExists(PRATA):
        escrita.mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(PRATA)
    else:
        escrita.partitionBy("year").saveAsTable(PRATA)


def conferir_ano(year: int) -> bool:
    bronze = spark.table(BRONZE).filter(F.col("year") == year).agg(
        F.count(F.lit(1)).alias("linhas"), F.sum((F.trim("ceg") == SEM_CEG).cast("int")).alias("sem_ceg"),
        F.sum((F.trim(F.coalesce("val_geracao", F.lit(""))) != "").cast("int")).alias("com_geracao")).first()
    tabela = spark.table(PRATA).filter(F.col("year") == year)
    prata = tabela.agg(
        F.count(F.lit(1)).alias("linhas"), F.sum(F.col("ceg").isNull().cast("int")).alias("sem_ceg"),
        F.count("generation_mw_avg").alias("com_geracao"), F.count("observed_at_local").alias("com_hora")).first()
    repetidas = tabela.groupBy("id_ons", "usina", "ceg", "observed_at_local").count().filter("count > 1").count()
    ok = (tuple(bronze) == (prata.linhas, prata.sem_ceg, prata.com_geracao)
          and prata.com_hora == prata.linhas and repetidas == 0)
    print(f"{year}: {prata.linhas} rows, {prata.sem_ceg} without CEG, {prata.com_geracao} with generation, "
          f"{repetidas} repetidas, {'OK' if ok else 'DIVERGE'}")
    return ok


def relogio() -> None:
    # With daylight saving at the source, the centre of January solar generation moves one hour up to 2019 and not in 2020.
    hora = F.hour("observed_at_local")
    print("mean hour of solar generation, January against March:")
    (spark.table(PRATA)
     .filter((F.col("tipo") == "FOTOVOLTAICA") & F.col("year").between(2018, 2020) & F.month("observed_at_local").isin(1, 3))
     .groupBy("year", F.month("observed_at_local").alias("mes"))
     .agg(F.round(F.sum(hora * F.col("generation_mw_avg")) / F.sum("generation_mw_avg"), 2).alias("hora_media"))
     .orderBy("year", "mes").show())


def sem_ceg() -> None:
    print("what the rows without CEG are, wind and solar:")
    (spark.table(PRATA).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
     .groupBy("tipo", F.col("ceg").isNull().alias("sem_ceg"), F.upper("usina").startswith("CONJ").alias("conjunto"))
     .agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct("usina").alias("usinas"),
          F.round(F.sum("generation_mw_avg") / 1e6, 1).alias("twh"))
     .orderBy("tipo", "sem_ceg", "conjunto").show(truncate=False))


def main() -> None:
    resultados = []
    for year in sorted(r.year for r in spark.table(BRONZE).select("year").distinct().collect()):
        load_year(year)
        resultados.append(conferir_ano(year))
    relogio()
    sem_ceg()
    if not all(resultados):
        raise SystemExit("ONS silver does not match bronze in some year")


if __name__ == "__main__":
    main()
