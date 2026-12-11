"""Ouro de performance: geração, clima da estação e corte, uma linha por usina ou conjunto e hora."""
from pyspark.sql import SparkSession, functions as F

GERACAO = "workspace.inmet.silver_ons_geracao"
CORTE = "workspace.inmet.silver_ons_corte"
JUNCAO = "workspace.inmet.silver_ons_estacao"
MEDICAO = "workspace.inmet.silver_medicao"
OURO = "workspace.inmet.gold_ons_performance"
# O ONS publica no horário de Brasília e segue o horário de verão.
FUSO = "America/Sao_Paulo"
# O INMET carimba o fim da hora medida e o ONS, o começo.
HORAS_ATE_O_CARIMBO_DO_INMET = 1
TIPO_DA_FONTE = {"eolica": "EOLIELÉTRICA", "solar": "FOTOVOLTAICA"}
CHAVE = ["tipo", "unidade", "data_hora_local"]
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
            .groupBy("tipo", unidade().alias("unidade"), "data_hora_local", "ano")
            .agg(F.sum("geracao_mwmed").alias("geracao_mwmed"), F.max("uf").alias("uf"),
                 F.max("usina").alias("nome")))


def corte_por_hora():
    mapa = F.create_map(*[F.lit(v) for par in TIPO_DA_FONTE.items() for v in par])
    frustrada = F.coalesce("nao_realizada_mwmed", F.lit(0.0))
    return (spark.table(CORTE)
            .withColumn("unidade", unidade())
            .replace(CODIGO_ATUAL, subset=["unidade"])
            .groupBy(mapa[F.col("fonte")].alias("tipo"), "unidade",
                     F.date_trunc("hour", "data_hora_local").alias("data_hora_local"))
            .agg(F.count("limite_mwmed").alias("meias_horas_com_limite"),
                 F.avg("geracao_mwmed").alias("geracao_no_corte_mwmed"),
                 F.avg("referencia_mwmed").alias("referencia_mwmed"),
                 F.avg(frustrada).alias("frustrada_mwmed"),
                 # A razão da meia hora que mais perdeu; linha sem razão não concorre.
                 F.max_by("razao", F.when(F.col("razao").isNotNull(), frustrada)).alias("razao")))


def clima(horas: int):
    return spark.table(MEDICAO).select(
        F.col("cod").alias("estacao"),
        (F.col("data_hora_utc") - F.expr(f"INTERVAL {horas} HOURS")).alias("data_hora_utc"),
        "vento_vel_ms", "radiacao_kjm2")


def com_estacao():
    return (geracao_por_hora()
            .withColumn("data_hora_utc", F.to_utc_timestamp("data_hora_local", FUSO))
            .join(spark.table(JUNCAO).select("tipo", "unidade", "ano", "estacao", "km"), ["tipo", "unidade", "ano"], "left")
            # A estação foi escolhida pelo código da origem, então a troca vem depois dessa junção.
            .replace(CODIGO_ATUAL, subset=["unidade"]))


def montar():
    # Sem linha no corte as colunas ficam nulas: é desconhecido, e não zero.
    return (com_estacao()
            .join(clima(HORAS_ATE_O_CARIMBO_DO_INMET), ["estacao", "data_hora_utc"], "left")
            .join(corte_por_hora().drop("geracao_no_corte_mwmed"), CHAVE, "left"))


def conferir() -> bool:
    ouro = spark.table(OURO)
    esperado, gravado = geracao_por_hora().count(), ouro.count()
    repetidas = ouro.groupBy(*CHAVE).count().filter("count > 1").count()
    print(f"{OURO}: {gravado} linhas, {esperado} horas de geração, {repetidas} repetidas")

    print("\ncorte sem hora de geração correspondente, e quanto o resto concorda:")
    (corte_por_hora().join(ouro.select(*CHAVE, "geracao_mwmed"), CHAVE, "left")
     .groupBy("tipo", F.year("data_hora_local").alias("ano")).agg(
         F.count(F.lit(1)).alias("horas_no_corte"),
         F.sum(F.col("geracao_mwmed").isNull().cast("int")).alias("sem_geracao"),
         F.round(100 * F.avg((F.abs(F.col("geracao_mwmed") - F.col("geracao_no_corte_mwmed")) <= 0.01).cast("int")), 1)
         .alias("geracao_igual_pct"))
     .orderBy("tipo", "ano").show())
    return gravado == esperado and repetidas == 0


def resumo() -> None:
    conhecido = F.col("meias_horas_com_limite").isNotNull()
    gerada_com_corte = F.sum(F.when(conhecido, F.col("geracao_mwmed")))
    frustrada = F.sum("frustrada_mwmed")
    print("energia por ano, com o corte só onde ele é conhecido:")
    (spark.table(OURO).groupBy("tipo", "ano").agg(
        F.round(F.sum("geracao_mwmed") / 1e6, 1).alias("gerada_twh"),
        F.round(frustrada / 1e6, 2).alias("frustrada_twh"),
        F.round(100 * frustrada / (frustrada + gerada_com_corte), 1).alias("frustrada_pct"),
        F.round(100 * F.avg(conhecido.cast("int")), 1).alias("horas_com_corte_pct"),
        F.round(100 * F.avg((F.col("vento_vel_ms").isNotNull() | F.col("radiacao_kjm2").isNotNull()).cast("int")), 1)
        .alias("horas_com_clima_pct"))
     .orderBy("tipo", "ano").show(40))


def alinhamento() -> None:
    """Correlação entre geração e clima, por usina, para cada deslocamento da hora do INMET."""
    base = com_estacao().filter(F.col("estacao").isNotNull())
    for horas in (0, 1, 2):
        pares = base.join(clima(horas), ["estacao", "data_hora_utc"])
        for tipo, medida in (("FOTOVOLTAICA", "radiacao_kjm2"), ("EOLIELÉTRICA", "vento_vel_ms")):
            r = (pares.filter((F.col("tipo") == tipo) & F.col(medida).isNotNull())
                 .groupBy("unidade").agg(F.corr("geracao_mwmed", medida).alias("r"),
                                         F.sum("geracao_mwmed").alias("mwh"))
                 .filter(F.col("r").isNotNull())
                 .agg((F.sum(F.col("r") * F.col("mwh")) / F.sum("mwh")).alias("r")).first().r)
            print(f"{tipo}, INMET {horas} h depois do ONS: correlação {r:.3f}" if r is not None else f"{tipo}: sem pares")


def main() -> None:
    montar().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("ano").saveAsTable(OURO)
    ok = conferir()
    resumo()
    alinhamento()
    if not ok:
        raise SystemExit("a ouro de performance não fecha com a geração")


if __name__ == "__main__":
    main()
