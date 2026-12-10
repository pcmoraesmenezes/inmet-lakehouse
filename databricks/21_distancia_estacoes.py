"""Mede a que distância da geração eólica e solar há estação com dado, para escolher o limite da junção."""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from etl import proximidade

GERACAO = "workspace.inmet.silver_ons_geracao"
LIGACAO = "workspace.inmet.silver_ons_usina_local"
MEDICAO = "workspace.inmet.silver_medicao"
ESTACAO = "workspace.inmet.silver_estacao_ano"
LIMITES_KM = [10, 25, 50, 75, 100, 150, 200]
# Dia com dado: 18 horas de vento, ou 10 horas com radiacao positiva. Os mesmos cortes dos mapas do painel.
MEDIDA_DO_TIPO = {"EOLIELÉTRICA": "dias_vento", "FOTOVOLTAICA": "dias_sol"}
DIAS_MINIMOS = [330, 183]

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def geracao_por_ano() -> pd.DataFrame:
    conjunto = F.upper("usina").startswith("CONJ")
    unidade = F.when(F.col("ceg").isNotNull(), F.trim("ceg")).when(conjunto, F.upper(F.trim("id_ons")))
    return (spark.table(GERACAO).filter(F.col("tipo").isin(*MEDIDA_DO_TIPO))
            .groupBy("tipo", unidade.alias("unidade"), "ano").agg(F.sum("geracao_mwmed").alias("mwh"))
            .filter(F.col("unidade").isNotNull() & F.col("mwh").isNotNull())).toPandas()


def ligacao() -> pd.DataFrame:
    df = spark.table(LIGACAO).select("unidade", "inicio", "fim", "lat", "lon", "tem_coordenada").toPandas()
    return df.assign(inicio=pd.to_datetime(df.inicio), fim=pd.to_datetime(df.fim))


def estacoes() -> pd.DataFrame:
    dias = (spark.table(MEDICAO).groupBy("cod", "ano", F.to_date("data_hora_utc").alias("dia"))
            .agg(F.count("vento_vel_ms").alias("vento"), F.sum((F.col("radiacao_kjm2") > 0).cast("int")).alias("sol"))
            .groupBy("cod", "ano").agg(F.sum((F.col("vento") >= 18).cast("int")).alias("dias_vento"),
                                       F.sum((F.col("sol") >= 10).cast("int")).alias("dias_sol")))
    locais = spark.table(ESTACAO).filter("em_uf").select("cod", "ano", "lat", "lon")
    return dias.join(locais, ["cod", "ano"]).toPandas()


def main() -> None:
    pontos = proximidade.pontos_por_ano(geracao_por_ano(), ligacao())
    todas = estacoes()
    sem_local = pontos[pontos.lat.isna()].mwh.sum() / pontos.mwh.sum()
    print(f"energia ligável sem coordenada no ano: {100 * sem_local:.1f}%")
    for minimo in DIAS_MINIMOS:
        medidas = pd.concat([proximidade.mais_proxima(pontos[pontos.tipo == tipo], todas[todas[medida] >= minimo])
                             for tipo, medida in MEDIDA_DO_TIPO.items()], ignore_index=True)
        print(f"\nestação com ao menos {minimo} dias de dado no ano")
        print("percentual da energia com estação até:")
        print(proximidade.cobertura(medidas, LIMITES_KM).to_string())
        com_km = medidas.dropna(subset=["km"]).sort_values("km")
        for tipo, grupo in com_km.groupby("tipo"):
            acumulado = grupo.mwh.cumsum() / grupo.mwh.sum()
            cortes = {f"{int(q * 100)}%": round(float(grupo.km[acumulado >= q].iloc[0]), 1) for q in (0.25, 0.5, 0.75, 0.9)}
            print(f"{tipo}: distância que cobre cada fatia da energia, em km: {cortes}")


if __name__ == "__main__":
    main()
