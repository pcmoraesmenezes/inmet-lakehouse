"""Feature table to forecast the generation of each plant or group one day ahead."""
from pyspark.sql import SparkSession, Window, functions as F

OURO = "workspace.gold.plant_performance"
ATRIBUTOS = "workspace.gold.forecast_features"
PRIMEIRO_ANO = 2022
HORA = 3600
UNIDADE = ["tipo", "unidade"]

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def instante():
    return F.unix_timestamp("observed_at_utc")


def atraso(coluna: str, horas: int):
    # Window by time and not by row: a missing hour stays empty instead of pulling the previous one.
    janela = Window.partitionBy(*UNIDADE).orderBy(instante()).rangeBetween(-horas * HORA, -horas * HORA)
    return F.max(coluna).over(janela)


def montar():
    # Nothing younger than 24 hours goes in: the forecast is made at the end of the day before.
    mesma_hora = (Window.partitionBy(*UNIDADE, F.hour("observed_at_utc")).orderBy(instante())
                  .rangeBetween(-7 * 24 * HORA, -24 * HORA))
    return (spark.table(OURO).filter(F.col("year") >= PRIMEIRO_ANO - 1).select(
        *UNIDADE, "observed_at_utc", "year",
        F.col("generation_mw_avg").alias("alvo"),
        F.col("meias_horas_com_limite").alias("limite_no_alvo"),
        F.hour("observed_at_local").alias("hora"),
        F.month("observed_at_local").alias("mes"),
        atraso("generation_mw_avg", 24).alias("geracao_24h"),
        atraso("generation_mw_avg", 48).alias("geracao_48h"),
        atraso("generation_mw_avg", 168).alias("geracao_168h"),
        F.avg("generation_mw_avg").over(mesma_hora).alias("media_7_dias"),
        atraso("meias_horas_com_limite", 24).alias("limite_24h"),
        atraso("wind_speed_ms", 24).alias("vento_24h"),
        atraso("radiation_kj_m2", 24).alias("radiacao_24h"))
        .filter((F.col("year") >= PRIMEIRO_ANO) & F.col("alvo").isNotNull()))


def main() -> None:
    montar().write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("year").saveAsTable(ATRIBUTOS)
    (spark.table(ATRIBUTOS).groupBy("tipo", "year").agg(
        F.count(F.lit(1)).alias("linhas"),
        F.countDistinct("unidade").alias("unidades"),
        F.count("geracao_24h").alias("com_ontem"),
        F.count("vento_24h").alias("com_vento"),
        F.count("radiacao_24h").alias("com_radiacao"))
     .orderBy("tipo", "year").show())


if __name__ == "__main__":
    main()
