"""Measures how far from wind and solar generation there is a station with data and writes the join with the chosen limit."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from core import proximity
from core.dimension import nativo

GERACAO = "workspace.silver.ons_generation"
LIGACAO = "workspace.silver.ons_plant_location"
MEDICAO = "workspace.silver.measurement"
ESTACAO = "workspace.silver.station_year"
LIMITES_KM = [10, 25, 50, 75, 100, 150, 200]
# Day with data: 18 hours of wind, or 10 hours with positive radiation. The same cuts as the dashboard maps.
MEDIDA_DO_TIPO = {"EOLIELÉTRICA": "dias_vento", "FOTOVOLTAICA": "dias_sol"}
DIAS_MINIMOS = [330, 183]
# Limit and requirement of the stored join.
LIMITE_KM = 100
DIAS_DA_JUNCAO = 183
TABELA = "workspace.silver.ons_nearest_station"

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def geracao_por_ano() -> pd.DataFrame:
    conjunto = F.upper("usina").startswith("CONJ")
    unidade = F.when(F.col("ceg").isNotNull(), F.trim("ceg")).when(conjunto, F.upper(F.trim("id_ons")))
    return (spark.table(GERACAO).filter(F.col("tipo").isin(*MEDIDA_DO_TIPO))
            .groupBy("tipo", unidade.alias("unidade"), "year").agg(F.sum("generation_mw_avg").alias("mwh"))
            .filter(F.col("unidade").isNotNull() & F.col("mwh").isNotNull())).toPandas()


def ligacao() -> pd.DataFrame:
    df = spark.table(LIGACAO).select("unidade", "inicio", "fim", "lat", "lon", "has_coordinates").toPandas()
    return df.assign(inicio=pd.to_datetime(df.inicio), fim=pd.to_datetime(df.fim))


def estacoes() -> pd.DataFrame:
    dias = (spark.table(MEDICAO).groupBy("station_code", "year", F.to_date("observed_at_utc").alias("dia"))
            .agg(F.count("wind_speed_ms").alias("vento"), F.sum((F.col("radiation_kj_m2") > 0).cast("int")).alias("sol"))
            .groupBy("station_code", "year").agg(F.sum((F.col("vento") >= 18).cast("int")).alias("dias_vento"),
                                       F.sum((F.col("sol") >= 10).cast("int")).alias("dias_sol")))
    locais = spark.table(ESTACAO).filter("in_state").select("station_code", "year", "lat", "lon")
    return dias.join(locais, ["station_code", "year"]).toPandas()


def gravar(tabela: pd.DataFrame) -> None:
    linhas = [tuple(None if pd.isna(v) else nativo(v) for v in r) for r in tabela.itertuples(index=False)]
    esquema = "tipo string, unidade string, year int, estacao string, km double"
    (spark.createDataFrame(linhas, schema=esquema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(TABELA))


def main() -> None:
    pontos = proximity.points_by_year(geracao_por_ano(), ligacao())
    todas = estacoes()
    sem_local = pontos[pontos.lat.isna()].mwh.sum() / pontos.mwh.sum()
    print(f"linkable energy without coordinates in the year: {100 * sem_local:.1f}%")
    for minimo in DIAS_MINIMOS:
        medidas = pd.concat([proximity.nearest(pontos[pontos.tipo == tipo], todas[todas[medida] >= minimo])
                             for tipo, medida in MEDIDA_DO_TIPO.items()], ignore_index=True)
        if minimo == DIAS_DA_JUNCAO:
            tabela = proximity.juncao(medidas, LIMITE_KM)
            gravar(tabela)
            print(f"\n{TABELA}: {len(tabela)} rows, {int(tabela.estacao.notna().sum())} with a station within {LIMITE_KM} km")
        print(f"\nstation with at least {minimo} days of data in the year")
        print("share of energy with a station within:")
        print(proximity.cobertura(medidas, LIMITES_KM).to_string())
        com_km = medidas.dropna(subset=["km"]).sort_values("km")
        for tipo, grupo in com_km.groupby("tipo"):
            acumulado = grupo.mwh.cumsum() / grupo.mwh.sum()
            cortes = {f"{int(q * 100)}%": round(float(grupo.km[acumulado >= q].iloc[0]), 1) for q in (0.25, 0.5, 0.75, 0.9)}
            print(f"{tipo}: distance that covers each share of the energy, in km: {cortes}")


if __name__ == "__main__":
    main()
