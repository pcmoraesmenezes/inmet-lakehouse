"""Tabela de atributos para prever a geração de cada usina ou conjunto com um dia de antecedência."""
from pyspark.sql import SparkSession, Window, functions as F

OURO = "workspace.inmet.gold_ons_performance"
ATRIBUTOS = "workspace.inmet.gold_ons_atributos"
PRIMEIRO_ANO = 2022
HORA = 3600
UNIDADE = ["tipo", "unidade"]

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def instante():
    return F.unix_timestamp("data_hora_utc")


def atraso(coluna: str, horas: int):
    # Janela por tempo e não por linha: hora que falta fica vazia em vez de puxar a anterior.
    janela = Window.partitionBy(*UNIDADE).orderBy(instante()).rangeBetween(-horas * HORA, -horas * HORA)
    return F.max(coluna).over(janela)


def montar():
    # Nada com menos de 24 horas entra: a previsão é feita no fim da véspera.
    mesma_hora = (Window.partitionBy(*UNIDADE, F.hour("data_hora_utc")).orderBy(instante())
                  .rangeBetween(-7 * 24 * HORA, -24 * HORA))
    return (spark.table(OURO).filter(F.col("ano") >= PRIMEIRO_ANO - 1).select(
        *UNIDADE, "data_hora_utc", "ano",
        F.col("geracao_mwmed").alias("alvo"),
        F.col("meias_horas_com_limite").alias("limite_no_alvo"),
        F.hour("data_hora_local").alias("hora"),
        F.month("data_hora_local").alias("mes"),
        atraso("geracao_mwmed", 24).alias("geracao_24h"),
        atraso("geracao_mwmed", 48).alias("geracao_48h"),
        atraso("geracao_mwmed", 168).alias("geracao_168h"),
        F.avg("geracao_mwmed").over(mesma_hora).alias("media_7_dias"),
        atraso("meias_horas_com_limite", 24).alias("limite_24h"),
        atraso("vento_vel_ms", 24).alias("vento_24h"),
        atraso("radiacao_kjm2", 24).alias("radiacao_24h"))
        .filter((F.col("ano") >= PRIMEIRO_ANO) & F.col("alvo").isNotNull()))


def main() -> None:
    montar().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("ano").saveAsTable(ATRIBUTOS)
    (spark.table(ATRIBUTOS).groupBy("tipo", "ano").agg(
        F.count(F.lit(1)).alias("linhas"),
        F.countDistinct("unidade").alias("unidades"),
        F.count("geracao_24h").alias("com_ontem"),
        F.count("vento_24h").alias("com_vento"),
        F.count("radiacao_24h").alias("com_radiacao"))
     .orderBy("tipo", "ano").show())


if __name__ == "__main__":
    main()
