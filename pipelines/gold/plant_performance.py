"""Ouro de performance: geração, clima da estação e corte, uma linha por usina ou conjunto e hora."""
from pyspark.sql import SparkSession, functions as F

GERACAO = "workspace.silver.ons_generation"
CORTE = "workspace.silver.ons_curtailment"
JUNCAO = "workspace.silver.ons_nearest_station"
MEDICAO = "workspace.silver.measurement"
OURO = "workspace.gold.plant_performance"
# O ONS publica no horário de Brasília e segue o horário de verão.
FUSO = "America/Sao_Paulo"
# O INMET carimba o fim da hora medida e o ONS, o começo.
HORAS_ATE_O_CARIMBO_DO_INMET = 1
TIPO_DA_FONTE = {"eolica": "EOLIELÉTRICA", "solar": "FOTOVOLTAICA"}
CHAVE = ["tipo", "unidade", "observed_at_local"]
# O ONS trocou o código destes conjuntos, e a geração e o corte não trocaram nos mesmos meses.
CODIGO_ATUAL = {"BACLAX": "CJU_BACLA", "BACLA2X": "CJU_BACLA2", "BA4ECLA": "CJU_BA4ECLA"}

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def unidade():
    return F.when(F.col("ceg").isNotNull(), F.trim("ceg")).otherwise(F.upper(F.trim("id_ons")))


def geracao_por_hora():
    # Linha sem ceg que não é conjunto soma usinas sem dizer quais, e não tem local.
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
                 # A razão da meia hora que mais perdeu; linha sem razão não concorre.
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
            # A estação foi escolhida pelo código da origem, então a troca vem depois dessa junção.
            .replace(CODIGO_ATUAL, subset=["unidade"]))


def montar():
    # Sem linha no corte as colunas ficam nulas: é desconhecido, e não zero.
    return (com_estacao()
            .join(clima(HORAS_ATE_O_CARIMBO_DO_INMET), ["estacao", "observed_at_utc"], "left")
            .join(corte_por_hora().drop("geracao_no_corte_mwmed"), CHAVE, "left"))


def conferir() -> bool:
    ouro = spark.table(OURO)
    esperado, gravado = geracao_por_hora().count(), ouro.count()
    repetidas = ouro.groupBy(*CHAVE).count().filter("count > 1").count()
    print(f"{OURO}: {gravado} linhas, {esperado} horas de geração, {repetidas} repetidas")

    print("\ncorte sem hora de geração correspondente, e quanto o resto concorda:")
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
    print("energia por ano, com o corte só onde ele é conhecido:")
    (spark.table(OURO).groupBy("tipo", "year").agg(
        F.round(F.sum("generation_mw_avg") / 1e6, 1).alias("gerada_twh"),
        F.round(frustrada / 1e6, 2).alias("frustrada_twh"),
        F.round(100 * frustrada / (frustrada + gerada_com_corte), 1).alias("frustrada_pct"),
        F.round(100 * F.avg(conhecido.cast("int")), 1).alias("horas_com_corte_pct"),
        F.round(100 * F.avg((F.col("wind_speed_ms").isNotNull() | F.col("radiation_kj_m2").isNotNull()).cast("int")), 1)
        .alias("horas_com_clima_pct"))
     .orderBy("tipo", "year").show(40))


def alinhamento() -> None:
    """Correlação entre geração e clima, por usina, para cada deslocamento da hora do INMET."""
    base = com_estacao().filter(F.col("estacao").isNotNull())
    for horas in (0, 1, 2):
        pares = base.join(clima(horas), ["estacao", "observed_at_utc"])
        for tipo, medida in (("FOTOVOLTAICA", "radiation_kj_m2"), ("EOLIELÉTRICA", "wind_speed_ms")):
            r = (pares.filter((F.col("tipo") == tipo) & F.col(medida).isNotNull())
                 .groupBy("unidade").agg(F.corr("generation_mw_avg", medida).alias("r"),
                                         F.sum("generation_mw_avg").alias("mwh"))
                 .filter(F.col("r").isNotNull())
                 .agg((F.sum(F.col("r") * F.col("mwh")) / F.sum("mwh")).alias("r")).first().r)
            print(f"{tipo}, INMET {horas} h depois do ONS: correlação {r:.3f}" if r is not None else f"{tipo}: sem pares")


def main() -> None:
    montar().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").saveAsTable(OURO)
    ok = conferir()
    resumo()
    alinhamento()
    if not ok:
        raise SystemExit("a ouro de performance não fecha com a geração")


if __name__ == "__main__":
    main()
