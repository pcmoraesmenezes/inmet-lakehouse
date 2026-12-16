"""Ouro: estrela de Kimball do clima de MG, com estacao versionada, calendario, hora e o fato por estacao e hora."""
import sys
from datetime import date
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(RAIZ))

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

from core.dimension import nativo, versionar
from core.transform import COLUNAS_MEDIDA, DESLOCAMENTO_LOCAL_H, periodo_do_dia

ESTACAO_ANO = "workspace.silver.station_year"
MEDICAO = "workspace.silver.measurement"
DIM_ESTACAO = "workspace.gold.dim_station"
DIM_DATA = "workspace.gold.dim_date"
DIM_HORA = "workspace.gold.dim_hour"
FATO = "workspace.gold.fact_measurement_hourly"
# None recarrega o fato de todos os anos da prata. A dimensão é sempre refeita inteira: a chave estável
# (cod e first_year) mantém valendo o fato dos anos que não foram recarregados.
ANOS = None
DIAS_DA_SEMANA = ["segunda-feira", "terca-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sabado", "domingo"]

ESQUEMA_DIM_ESTACAO = StructType([
    StructField("station_sk", LongType()), StructField("cod", StringType()), StructField("nome", StringType()),
    StructField("uf", StringType()), StructField("regiao", StringType()), StructField("lat", DoubleType()),
    StructField("lon", DoubleType()), StructField("alt", DoubleType()), StructField("founded_on", DateType()),
    StructField("first_year", IntegerType()), StructField("last_year", IntegerType()), StructField("atual", BooleanType()),
])
ESQUEMA_DIM_DATA = StructType([
    StructField("date_sk", IntegerType()), StructField("data", DateType()), StructField("ano", IntegerType()),
    StructField("quarter", IntegerType()), StructField("mes", IntegerType()), StructField("dia", IntegerType()),
    StructField("day_of_week", StringType()), StructField("is_weekend", BooleanType()),
])
ESQUEMA_DIM_HORA = StructType([
    StructField("hour_utc", IntegerType()), StructField("hour_local", IntegerType()), StructField("periodo", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# date_sk e hour_utc saem do timestamp: com outro fuso de sessao a data mudaria.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def gravar_dimensao(quadro: pd.DataFrame, esquema: StructType, tabela: str) -> None:
    linhas = [tuple(nativo(v) for v in r) for r in quadro[[c.name for c in esquema]].itertuples(index=False)]
    (spark.createDataFrame(linhas, schema=esquema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(tabela))


def montar_dim_estacao() -> pd.DataFrame:
    estacoes = spark.table(ESTACAO_ANO).filter("in_state").toPandas()
    dimensao = versionar(estacoes)
    for cod, anos in estacoes.groupby("cod").ano:
        janelas = dimensao[dimensao.cod == cod]
        cobertos = {a for j in janelas.itertuples() for a in range(j.first_year, j.last_year + 1)}
        if not set(anos) <= cobertos:
            raise ValueError(f"{cod}: as versoes nao cobrem todos os anos da estacao")
    return dimensao


def montar_dim_data() -> pd.DataFrame:
    primeiro, ultimo = spark.table(MEDICAO).agg(F.min("ano"), F.max("ano")).first()
    dias = pd.date_range(date(primeiro, 1, 1), date(ultimo, 12, 31)).date
    return pd.DataFrame({
        "date_sk": [d.year * 10000 + d.month * 100 + d.day for d in dias], "data": dias,
        "ano": [d.year for d in dias], "quarter": [(d.month - 1) // 3 + 1 for d in dias],
        "mes": [d.month for d in dias], "dia": [d.day for d in dias],
        "day_of_week": [DIAS_DA_SEMANA[d.weekday()] for d in dias], "is_weekend": [d.weekday() >= 5 for d in dias],
    })


def montar_dim_hora() -> pd.DataFrame:
    horas = range(24)
    return pd.DataFrame({"hour_utc": horas, "hour_local": [(h + DESLOCAMENTO_LOCAL_H) % 24 for h in horas],
                         "periodo": [periodo_do_dia(h) for h in horas]})


def criar_tabela_fato() -> None:
    medidas = ", ".join(f"{c} DOUBLE" for c in COLUNAS_MEDIDA)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FATO} (station_sk BIGINT, date_sk INT, hour_utc INT, "
              f"observed_at_utc TIMESTAMP, {medidas}, ano INT) USING DELTA")


def estacoes_ano_validas():
    return spark.table(ESTACAO_ANO).filter("in_state").select("cod", "ano")


def carregar_fato(ano: int) -> None:
    silver = (spark.table(MEDICAO).filter(F.col("ano") == ano)
              .join(estacoes_ano_validas(), ["cod", "ano"], "left_semi").alias("s"))
    dimensao = F.broadcast(spark.table(DIM_ESTACAO).select("station_sk", "cod", "first_year", "last_year")).alias("d")
    junta = (F.col("s.cod") == F.col("d.cod")) & F.col("s.ano").between(F.col("d.first_year"), F.col("d.last_year"))
    fato = silver.join(dimensao, junta).select(
        F.col("d.station_sk").alias("station_sk"),
        F.date_format("s.observed_at_utc", "yyyyMMdd").cast("int").alias("date_sk"),
        F.hour("s.observed_at_utc").alias("hour_utc"),
        F.col("s.observed_at_utc").alias("observed_at_utc"),
        *[F.col(f"s.{c}") for c in COLUNAS_MEDIDA],
        F.col("s.ano").alias("ano"),
    )
    (fato.write.format("delta").mode("overwrite").option("replaceWhere", f"ano = {ano}").saveAsTable(FATO))


def conferir_ano(ano: int) -> bool:
    silver = spark.table(MEDICAO).filter(F.col("ano") == ano).join(estacoes_ano_validas(), ["cod", "ano"], "left_semi")
    fato = spark.table(FATO).filter(F.col("ano") == ano)
    na_prata, no_fato = silver.count(), fato.count()
    duplicadas = fato.groupBy("station_sk", "observed_at_utc").count().filter("count > 1").count()
    sem_data = fato.join(spark.table(DIM_DATA), "date_sk", "left_anti").count()
    sem_hora = fato.join(spark.table(DIM_HORA), "hour_utc", "left_anti").count()
    contar = [F.count(c).alias(c) for c in COLUNAS_MEDIDA]
    medidas_iguais = silver.agg(*contar).first() == fato.agg(*contar).first()
    ok = na_prata == no_fato and duplicadas == 0 and sem_data == 0 and sem_hora == 0 and medidas_iguais
    print(f"{ano}: prata das estacoes validas {na_prata}, fato {no_fato}, duplicadas {duplicadas}, sem data {sem_data}, "
          f"sem hora {sem_hora}, contagens das medidas {'OK' if medidas_iguais else 'DIFEREM'}")
    return ok


def anos_orfaos() -> list[int]:
    """Anos do fato com linha que nenhuma versão da dimensão cobre."""
    dim = spark.table(DIM_ESTACAO).select("station_sk", "first_year", "last_year").alias("d")
    fato = spark.table(FATO).select("station_sk", "ano").distinct().alias("f")
    cobre = (F.col("f.station_sk") == F.col("d.station_sk")) & F.col("f.ano").between(F.col("d.first_year"), F.col("d.last_year"))
    return sorted(r.ano for r in fato.join(dim, cobre, "left_anti").select("ano").distinct().collect())


def gravar_dimensoes() -> None:
    dim_estacao = montar_dim_estacao()
    gravar_dimensao(dim_estacao, ESQUEMA_DIM_ESTACAO, DIM_ESTACAO)
    gravar_dimensao(montar_dim_data(), ESQUEMA_DIM_DATA, DIM_DATA)
    gravar_dimensao(montar_dim_hora(), ESQUEMA_DIM_HORA, DIM_HORA)
    versionadas = dim_estacao.groupby("cod").size()
    print(f"dim_station: {len(dim_estacao)} linhas, {dim_estacao.cod.nunique()} estacoes, "
          f"{int((versionadas > 1).sum())} com mais de uma versao")
    print(f"dim_date: {spark.table(DIM_DATA).count()} dias | dim_hour: {spark.table(DIM_HORA).count()} horas")


def main() -> None:
    gravar_dimensoes()
    criar_tabela_fato()
    anos = ANOS or sorted(r.ano for r in spark.table(MEDICAO).select("ano").distinct().collect())
    resultados = []
    for ano in anos:
        carregar_fato(ano)
        resultados.append(conferir_ano(ano))
    print(f"\ngold_fato_medicao_hora: {spark.table(FATO).count()} linhas")
    if not all(resultados):
        raise SystemExit("a ouro nao fecha com a prata em algum ano")


if __name__ == "__main__":
    main()
