"""Tables of the dashboard steps: where and at which hour of the day generation was lost."""
from pyspark.sql import SparkSession, functions as F

OURO = "workspace.gold.plant_performance"
# First year with published curtailment for wind and for solar.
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
    # Only the hours in which curtailment is known enter the possible total.
    quadro = spark.table(OURO).filter((F.col("year") == ANO) & F.col("frustrada_mwmed").isNotNull())
    degrau(quadro, "state").show(60)
    degrau(quadro.withColumn("hora", F.hour("observed_at_local")), "hora").show(60)


if __name__ == "__main__":
    main()
