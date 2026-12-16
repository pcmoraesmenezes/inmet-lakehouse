"""Gold: Kimball star of the MG weather, with versioned station, calendar, hour and the fact per station and hour."""
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

from core.dimension import nativo, build_versions
from core.transform import MEASURE_COLUMNS, LOCAL_OFFSET_H, day_period

ESTACAO_ANO = "workspace.silver.station_year"
MEDICAO = "workspace.silver.measurement"
DIM_ESTACAO = "workspace.gold.dim_station"
DIM_DATA = "workspace.gold.dim_date"
DIM_HORA = "workspace.gold.dim_hour"
FATO = "workspace.gold.fact_measurement_hourly"
# None reloads the fact of every silver year. The dimension is always rebuilt whole: the stable key
# (code and first year) keeps the fact of the years that were not reloaded valid.
YEARS = None
DIAS_DA_SEMANA = ["segunda-feira", "terca-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sabado", "domingo"]

ESQUEMA_DIM_ESTACAO = StructType([
    StructField("station_sk", LongType()), StructField("station_code", StringType()), StructField("name", StringType()),
    StructField("state", StringType()), StructField("region", StringType()), StructField("lat", DoubleType()),
    StructField("lon", DoubleType()), StructField("alt", DoubleType()), StructField("founded_on", DateType()),
    StructField("first_year", IntegerType()), StructField("last_year", IntegerType()), StructField("atual", BooleanType()),
])
ESQUEMA_DIM_DATA = StructType([
    StructField("date_sk", IntegerType()), StructField("data", DateType()), StructField("year", IntegerType()),
    StructField("quarter", IntegerType()), StructField("mes", IntegerType()), StructField("dia", IntegerType()),
    StructField("day_of_week", StringType()), StructField("is_weekend", BooleanType()),
])
ESQUEMA_DIM_HORA = StructType([
    StructField("hour_utc", IntegerType()), StructField("hour_local", IntegerType()), StructField("periodo", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# date_sk and hour_utc come from the timestamp: with another session time zone the date would change.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def gravar_dimensao(quadro: pd.DataFrame, esquema: StructType, tabela: str) -> None:
    linhas = [tuple(nativo(v) for v in r) for r in quadro[[c.name for c in esquema]].itertuples(index=False)]
    (spark.createDataFrame(linhas, schema=esquema).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(tabela))


def montar_dim_estacao() -> pd.DataFrame:
    estacoes = spark.table(ESTACAO_ANO).filter("in_state").toPandas()
    dimensao = build_versions(estacoes)
    for station_code, anos in estacoes.groupby("station_code").year:
        janelas = dimensao[dimensao.station_code == station_code]
        cobertos = {a for j in janelas.itertuples() for a in range(j.first_year, j.last_year + 1)}
        if not set(anos) <= cobertos:
            raise ValueError(f"{station_code}: the versions do not cover every year of the station")
    return dimensao


def montar_dim_data() -> pd.DataFrame:
    primeiro, ultimo = spark.table(MEDICAO).agg(F.min("year"), F.max("year")).first()
    dias = pd.date_range(date(primeiro, 1, 1), date(ultimo, 12, 31)).date
    return pd.DataFrame({
        "date_sk": [d.year * 10000 + d.month * 100 + d.day for d in dias], "data": dias,
        "year": [d.year for d in dias], "quarter": [(d.month - 1) // 3 + 1 for d in dias],
        "mes": [d.month for d in dias], "dia": [d.day for d in dias],
        "day_of_week": [DIAS_DA_SEMANA[d.weekday()] for d in dias], "is_weekend": [d.weekday() >= 5 for d in dias],
    })


def montar_dim_hora() -> pd.DataFrame:
    horas = range(24)
    return pd.DataFrame({"hour_utc": horas, "hour_local": [(h + LOCAL_OFFSET_H) % 24 for h in horas],
                         "periodo": [day_period(h) for h in horas]})


def criar_tabela_fato() -> None:
    medidas = ", ".join(f"{c} DOUBLE" for c in MEASURE_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {FATO} (station_sk BIGINT, date_sk INT, hour_utc INT, "
              f"observed_at_utc TIMESTAMP, {medidas}, year INT) USING DELTA")


def estacoes_ano_validas():
    return spark.table(ESTACAO_ANO).filter("in_state").select("station_code", "year")


def carregar_fato(year: int) -> None:
    silver = (spark.table(MEDICAO).filter(F.col("year") == year)
              .join(estacoes_ano_validas(), ["station_code", "year"], "left_semi").alias("s"))
    dimensao = F.broadcast(spark.table(DIM_ESTACAO).select("station_sk", "station_code", "first_year", "last_year")).alias("d")
    junta = (F.col("s.station_code") == F.col("d.station_code")) & F.col("s.year").between(F.col("d.first_year"), F.col("d.last_year"))
    fato = silver.join(dimensao, junta).select(
        F.col("d.station_sk").alias("station_sk"),
        F.date_format("s.observed_at_utc", "yyyyMMdd").cast("int").alias("date_sk"),
        F.hour("s.observed_at_utc").alias("hour_utc"),
        F.col("s.observed_at_utc").alias("observed_at_utc"),
        *[F.col(f"s.{c}") for c in MEASURE_COLUMNS],
        F.col("s.year").alias("year"),
    )
    (fato.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(FATO))


def conferir_ano(year: int) -> bool:
    silver = spark.table(MEDICAO).filter(F.col("year") == year).join(estacoes_ano_validas(), ["station_code", "year"], "left_semi")
    fato = spark.table(FATO).filter(F.col("year") == year)
    na_prata, no_fato = silver.count(), fato.count()
    duplicadas = fato.groupBy("station_sk", "observed_at_utc").count().filter("count > 1").count()
    sem_data = fato.join(spark.table(DIM_DATA), "date_sk", "left_anti").count()
    sem_hora = fato.join(spark.table(DIM_HORA), "hour_utc", "left_anti").count()
    contar = [F.count(c).alias(c) for c in MEASURE_COLUMNS]
    medidas_iguais = silver.agg(*contar).first() == fato.agg(*contar).first()
    ok = na_prata == no_fato and duplicadas == 0 and sem_data == 0 and sem_hora == 0 and medidas_iguais
    print(f"{year}: silver of valid stations {na_prata}, fact {no_fato}, duplicated {duplicadas}, without date {sem_data}, "
          f"without hour {sem_hora}, measure counts {'OK' if medidas_iguais else 'DIFFERENT'}")
    return ok


def anos_orfaos() -> list[int]:
    """Fact years with a row that no dimension version covers."""
    dim = spark.table(DIM_ESTACAO).select("station_sk", "first_year", "last_year").alias("d")
    fato = spark.table(FATO).select("station_sk", "year").distinct().alias("f")
    cobre = (F.col("f.station_sk") == F.col("d.station_sk")) & F.col("f.year").between(F.col("d.first_year"), F.col("d.last_year"))
    return sorted(r.year for r in fato.join(dim, cobre, "left_anti").select("year").distinct().collect())


def gravar_dimensoes() -> None:
    dim_estacao = montar_dim_estacao()
    gravar_dimensao(dim_estacao, ESQUEMA_DIM_ESTACAO, DIM_ESTACAO)
    gravar_dimensao(montar_dim_data(), ESQUEMA_DIM_DATA, DIM_DATA)
    gravar_dimensao(montar_dim_hora(), ESQUEMA_DIM_HORA, DIM_HORA)
    versionadas = dim_estacao.groupby("station_code").size()
    print(f"dim_station: {len(dim_estacao)} rows, {dim_estacao.station_code.nunique()} stations, "
          f"{int((versionadas > 1).sum())} with more than one version")
    print(f"dim_date: {spark.table(DIM_DATA).count()} dias | dim_hour: {spark.table(DIM_HORA).count()} horas")


def main() -> None:
    gravar_dimensoes()
    criar_tabela_fato()
    anos = YEARS or sorted(r.year for r in spark.table(MEDICAO).select("year").distinct().collect())
    resultados = []
    for year in anos:
        carregar_fato(year)
        resultados.append(conferir_ano(year))
    print(f"\ngold.fact_measurement_hourly: {spark.table(FATO).count()} rows")
    if not all(resultados):
        raise SystemExit("gold does not match silver in some year")


if __name__ == "__main__":
    main()
