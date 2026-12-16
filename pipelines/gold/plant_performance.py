"""Performance gold: generation, station weather and curtailment, one row per plant or group and hour."""
from pyspark.sql import SparkSession, functions as F

GERACAO = "workspace.silver.ons_generation"
CORTE = "workspace.silver.ons_curtailment"
JUNCAO = "workspace.silver.ons_nearest_station"
MEDICAO = "workspace.silver.measurement"
OURO = "workspace.gold.plant_performance"
# ONS publishes in Brasilia time and follows daylight saving.
FUSO = "America/Sao_Paulo"
# INMET stamps the end of the measured hour and ONS the beginning.
HORAS_ATE_O_CARIMBO_DO_INMET = 1
TIPO_DA_FONTE = {"eolica": "EOLIELÉTRICA", "solar": "FOTOVOLTAICA"}
CHAVE = ["tipo", "unidade", "observed_at_local"]
# ONS changed the code of these groups, and generation and curtailment did not change in the same months.
CODIGO_ATUAL = {"BACLAX": "CJU_BACLA", "BACLA2X": "CJU_BACLA2", "BA4ECLA": "CJU_BA4ECLA"}

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def unidade():
    return F.when(F.col("ceg").isNotNull(), F.trim("ceg")).otherwise(F.upper(F.trim("id_ons")))


def geracao_por_hora():
    # A row without CEG that is not a group adds plants without saying which, and has no location.
    com_local = F.col("ceg").isNotNull() | F.upper("usina").startswith("CONJ")
    return (spark.table(GERACAO).filter(F.col("tipo").isin(*TIPO_DA_FONTE.values()) & com_local)
            .groupBy("tipo", unidade().alias("unidade"), "observed_at_local", "year")
            .agg(F.sum("generation_mw_avg").alias("generation_mw_avg"), F.max("state").alias("state"),
                 F.max("usina").alias("name")))


def corte_por_hora():
    mapa = F.create_map(*[F.lit(v) for par in TIPO_DA_FONTE.items() for v in par])
    frustrada = F.coalesce("curtailed_mw_avg", F.lit(0.0))
    return (spark.table(CORTE)
            .withColumn("unidade", unidade())
            .replace(CODIGO_ATUAL, subset=["unidade"])
            .groupBy(mapa[F.col("fonte")].alias("tipo"), "unidade",
                     F.date_trunc("hour", "observed_at_local").alias("observed_at_local"))
            .agg(F.count("limit_mw_avg").alias("meias_horas_com_limite"),
                 F.avg("generation_mw_avg").alias("geracao_no_corte_mwmed"),
                 F.avg("reference_mw_avg").alias("reference_mw_avg"),
                 F.avg(frustrada).alias("frustrada_mwmed"),
                 # The reason of the half hour that lost most; a row without a reason does not compete.
                 F.max_by("razao", F.when(F.col("razao").isNotNull(), frustrada)).alias("razao")))


def clima(horas: int):
    return spark.table(MEDICAO).select(
        F.col("station_code").alias("estacao"),
        (F.col("observed_at_utc") - F.expr(f"INTERVAL {horas} HOURS")).alias("observed_at_utc"),
        "wind_speed_ms", "radiation_kj_m2")


def com_estacao():
    return (geracao_por_hora()
            .withColumn("observed_at_utc", F.to_utc_timestamp("observed_at_local", FUSO))
            .join(spark.table(JUNCAO).select("tipo", "unidade", "year", "estacao", "km"), ["tipo", "unidade", "year"], "left")
            # The station was chosen by the source code, so the swap comes after this join.
            .replace(CODIGO_ATUAL, subset=["unidade"]))


def montar():
    # Without a curtailment row the columns stay null: it is unknown, not zero.
    return (com_estacao()
            .join(clima(HORAS_ATE_O_CARIMBO_DO_INMET), ["estacao", "observed_at_utc"], "left")
            .join(corte_por_hora().drop("geracao_no_corte_mwmed"), CHAVE, "left"))


def conferir() -> bool:
    ouro = spark.table(OURO)
    esperado, gravado = geracao_por_hora().count(), ouro.count()
    repetidas = ouro.groupBy(*CHAVE).count().filter("count > 1").count()
    print(f"{OURO}: {gravado} rows, {esperado} generation hours, {repetidas} repeated")

    print("\ncurtailment without a matching generation hour, and how much the rest agrees:")
    (corte_por_hora().join(ouro.select(*CHAVE, "generation_mw_avg"), CHAVE, "left")
     .groupBy("tipo", F.year("observed_at_local").alias("year")).agg(
         F.count(F.lit(1)).alias("horas_no_corte"),
         F.sum(F.col("generation_mw_avg").isNull().cast("int")).alias("sem_geracao"),
         F.round(100 * F.avg((F.abs(F.col("generation_mw_avg") - F.col("geracao_no_corte_mwmed")) <= 0.01).cast("int")), 1)
         .alias("geracao_igual_pct"))
     .orderBy("tipo", "year").show())
    return gravado == esperado and repetidas == 0


def resumo() -> None:
    conhecido = F.col("meias_horas_com_limite").isNotNull()
    gerada_com_corte = F.sum(F.when(conhecido, F.col("generation_mw_avg")))
    frustrada = F.sum("frustrada_mwmed")
    print("energy per year, with curtailment only where it is known:")
    (spark.table(OURO).groupBy("tipo", "year").agg(
        F.round(F.sum("generation_mw_avg") / 1e6, 1).alias("gerada_twh"),
        F.round(frustrada / 1e6, 2).alias("frustrada_twh"),
        F.round(100 * frustrada / (frustrada + gerada_com_corte), 1).alias("frustrada_pct"),
        F.round(100 * F.avg(conhecido.cast("int")), 1).alias("horas_com_corte_pct"),
        F.round(100 * F.avg((F.col("wind_speed_ms").isNotNull() | F.col("radiation_kj_m2").isNotNull()).cast("int")), 1)
        .alias("horas_com_clima_pct"))
     .orderBy("tipo", "year").show(40))


def alinhamento() -> None:
    """Correlation between generation and weather, per plant, for each shift of the INMET hour."""
    base = com_estacao().filter(F.col("estacao").isNotNull())
    for horas in (0, 1, 2):
        pares = base.join(clima(horas), ["estacao", "observed_at_utc"])
        for tipo, medida in (("FOTOVOLTAICA", "radiation_kj_m2"), ("EOLIELÉTRICA", "wind_speed_ms")):
            r = (pares.filter((F.col("tipo") == tipo) & F.col(medida).isNotNull())
                 .groupBy("unidade").agg(F.corr("generation_mw_avg", medida).alias("r"),
                                         F.sum("generation_mw_avg").alias("mwh"))
                 .filter(F.col("r").isNotNull())
                 .agg((F.sum(F.col("r") * F.col("mwh")) / F.sum("mwh")).alias("r")).first().r)
            print(f"{tipo}, INMET {horas} h after ONS: correlation {r:.3f}" if r is not None else f"{tipo}: no pairs")


def main() -> None:
    montar().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").saveAsTable(OURO)
    ok = conferir()
    resumo()
    alinhamento()
    if not ok:
        raise SystemExit("performance gold does not match generation")


if __name__ == "__main__":
    main()
