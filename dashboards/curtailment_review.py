"""Tabelas dos degraus do painel: onde e em que hora do dia se deixou de gerar."""
from pyspark.sql import SparkSession, functions as F

OURO = "workspace.gold.plant_performance"
# Primeiro ano com corte publicado para o vento e para o sol.
ANO = 2024

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def degrau(quadro, coluna: str):
    frustrada = F.sum("frustrada_mwmed")
    return (quadro.groupBy("tipo", coluna).agg(
        F.round(100 * frustrada / (frustrada + F.sum("generation_mw_avg")), 1).alias("de_cada_100"),
        F.round(frustrada / 1e6, 2).alias("twh"),
        F.countDistinct("unidade").alias("usinas_ou_conjuntos"))
        .orderBy("tipo", coluna))


def main() -> None:
    # Só as horas em que o corte é conhecido entram no total possível.
    quadro = spark.table(OURO).filter((F.col("year") == ANO) & F.col("frustrada_mwmed").isNotNull())
    degrau(quadro, "state").show(60)
    degrau(quadro.withColumn("hora", F.hour("observed_at_local")), "hora").show(60)


if __name__ == "__main__":
    main()
