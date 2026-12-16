"""Silver: types and conforms bronze into station_year and measurement, counting everything it drops."""
import sys
from datetime import date, datetime
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType,
                               StructField, StructType)

from core import geo
from core.source_files import CODE_AND_NAME_IN_FILE
from core.quality import MAX_QUARANTINE_FRACTION, RULES
from core.transform import MEASURE_COLUMNS, FOUNDING_FORMATS, pick_format

BRONZE = "workspace.bronze.inmet_lines"
ESTACAO = "workspace.silver.station_year"
MEDICAO = "workspace.silver.measurement"
QUARENTENA = "workspace.silver.quarantine"
# Largest radiation that reaches the top of the atmosphere in one hour: 1361 W/m2 for 3600 s. Above it only the measure
# is nulled, and the rest of the row goes on.
LIMITE_RADIACAO_KJM2 = 5000
# None reprocesses every bronze year; on a redelivery, only the delivered year.
YEARS = None
DATA_LINE = F.col("c00").rlike(r"^\d{4}[-/]\d{2}[-/]\d{2}$")
ESQUEMA_ESTACAO = StructType([
    StructField("station_code", StringType()), StructField("name", StringType()), StructField("state", StringType()),
    StructField("region", StringType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("alt", DoubleType()), StructField("founded_on", DateType()), StructField("in_state", BooleanType()),
    StructField("year", IntegerType()), StructField("arquivo", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# The file time is UTC: with another session time zone the stored timestamp would shift.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def numero(coluna: str) -> str:
    return f"try_cast(nullif(nullif(regexp_replace({coluna}, ',', '.'), '-9999'), '') AS double)"


def sem_medida(coluna: str):
    return F.coalesce(F.col(coluna), F.lit("")).isin("", "-9999")


def data_de_fundacao(texto: str | None) -> date | None:
    try:
        return datetime.strptime(texto, pick_format(texto, FOUNDING_FORMATS)).date()
    except (TypeError, ValueError):
        return None


def nativo(valor):
    valor = valor.item() if hasattr(valor, "item") else valor
    return None if valor is None or (isinstance(valor, float) and valor != valor) else valor


def estacao_ano() -> pd.DataFrame:
    def do_cabecalho(prefixo: str, name: str):
        return F.max(F.when(F.col("c00").startswith(prefixo), F.col("c01"))).alias(name)

    df = (spark.table(BRONZE).filter(~DATA_LINE).groupBy("arquivo", "year")
          .agg(do_cabecalho("REGI", "region"), do_cabecalho("UF", "state"), do_cabecalho("LATITUDE", "lat"),
               do_cabecalho("LONGITUDE", "lon"), do_cabecalho("ALTITUDE", "alt"),
               do_cabecalho("DATA DE FUNDA", "fundacao"))
          .toPandas())
    for coluna in ("lat", "lon", "alt"):
        df[coluna] = pd.to_numeric(df[coluna].str.replace(",", "."), errors="coerce")
    contornos = geo.load_outlines()
    df["founded_on"] = df.fundacao.map(data_de_fundacao)
    df["in_state"] = [bool(pd.notna(la) and pd.notna(lo) and state in contornos and geo.is_in_state(lo, la, contornos[state]))
                   for la, lo, state in zip(df.lat, df.lon, df.state)]
    df = df.join(df.arquivo.str.extract(CODE_AND_NAME_IN_FILE))
    return df[["station_code", "name", "state", "region", "lat", "lon", "alt", "founded_on", "in_state", "year", "arquivo"]]


def gravar_estacoes() -> None:
    linhas = [tuple(nativo(v) for v in r) for r in estacao_ano().itertuples(index=False)]
    (spark.createDataFrame(linhas, schema=ESQUEMA_ESTACAO).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(ESTACAO))


def conferir_estacoes() -> bool:
    tabela = spark.table(ESTACAO)
    arquivos = spark.table(BRONZE).select("arquivo").distinct().count()
    n, sem_fundacao = tabela.count(), tabela.filter(F.col("founded_on").isNull()).count()
    fora = tabela.filter(~F.col("in_state")).select("station_code", "name", "state", "year", "lat", "lon").orderBy("station_code", "year")
    ok = n == arquivos and sem_fundacao == 0
    print(f"station_year: {n} rows for {arquivos} files, {sem_fundacao} without a founding date, "
          f"{fora.count()} rows with in_state false, {'OK' if ok else 'DIFFERENT'}")
    fora.show(50, truncate=False)
    return ok


def criar_tabela_medicao() -> None:
    medidas = ", ".join(f"{c} DOUBLE" for c in MEASURE_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {MEDICAO} "
              f"(station_code STRING, observed_at_utc TIMESTAMP, {medidas}, arquivo STRING, year INT) USING DELTA")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {QUARENTENA} "
              f"(station_code STRING, observed_at_utc TIMESTAMP, {medidas}, arquivo STRING, year INT, reasons STRING) USING DELTA")
    existentes = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {MEDICAO}").collect()}
    for name, regra in RULES.items():
        if f"delta.constraints.{name}".lower() not in existentes:
            spark.sql(f"ALTER TABLE {MEDICAO} ADD CONSTRAINT {name} CHECK ({regra})")


def preparar(year: int):
    quando = F.coalesce(
        F.expr("try_to_timestamp(concat(c00, ' ', c01), 'yyyy-MM-dd HH:mm')"),
        F.expr("try_to_timestamp(concat(c00, ' ', substring(c01, 1, 4)), 'yyyy/MM/dd HHmm')"),
    )
    medidas = [F.expr(numero(f"c{i:02d}")).alias(name) for i, name in zip(range(2, 19), MEASURE_COLUMNS)]
    return (spark.table(BRONZE).filter((F.col("year") == year) & DATA_LINE)
            .select(F.regexp_extract("arquivo", r"^INMET_[A-Z]+_[A-Z]{2}_([A-Z]\d+)_", 1).alias("station_code"), quando.alias("observed_at_utc"),
                    *medidas, "arquivo", "year"))


def com_motivos(df):
    """Adds to `reasons` the name of each rule the row breaks, empty when it passes."""
    mesma_linha = Window.partitionBy("station_code", "observed_at_utc", *MEASURE_COLUMNS).orderBy("arquivo")
    mesma_hora = Window.partitionBy("station_code", "observed_at_utc")
    marcado = (df.withColumn("copia", F.row_number().over(mesma_linha) > 1)
               # An identical copy leaves alone; an hour with different values leaves whole, as there is no way to choose.
               .withColumn("conflito", F.sum(F.when(~F.col("copia"), 1).otherwise(0)).over(mesma_hora) > 1))
    falhas = [F.when(~F.expr(regra), F.lit(name)) for name, regra in RULES.items()]
    falhas += [F.when(F.col("copia"), F.lit("linha_repetida")), F.when(F.col("conflito"), F.lit("hora_em_conflito"))]
    return marcado.withColumn("reasons", F.concat_ws(",", *falhas)).drop("copia", "conflito")


def gravar_ano(df, tabela: str, year: int) -> None:
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(tabela)


def load_year(year: int) -> int:
    preparado = preparar(year)
    sem_data = preparado.filter(F.col("observed_at_utc").isNull()).count()
    if sem_data:
        raise ValueError(f"{year}: {sem_data} rows without a readable date and time")
    anuladas = preparado.filter(F.col("radiation_kj_m2") > LIMITE_RADIACAO_KJM2).count()
    limpo = preparado.withColumn(
        "radiation_kj_m2", F.when(F.col("radiation_kj_m2") > LIMITE_RADIACAO_KJM2, F.lit(None)).otherwise(F.col("radiation_kj_m2")))
    alguma_medida = reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in MEASURE_COLUMNS])
    marcado = com_motivos(limpo.filter(alguma_medida))
    reprovadas = marcado.filter(F.col("reasons") != "")
    gravar_ano(reprovadas, QUARENTENA, year)
    na_quarentena, total = spark.table(QUARENTENA).filter(F.col("year") == year).count(), marcado.count()
    if na_quarentena > MAX_QUARANTINE_FRACTION * total:
        raise ValueError(f"{year}: {na_quarentena} of {total} rows rejected, year not published; see {QUARENTENA}")
    gravar_ano(marcado.filter(F.col("reasons") == "").drop("reasons"), MEDICAO, year)
    return anuladas


def conferir_ano(year: int, anuladas: int) -> bool:
    bronze = spark.table(BRONZE).filter((F.col("year") == year) & DATA_LINE)
    prata = spark.table(MEDICAO).filter(F.col("year") == year)
    quarentena = spark.table(QUARENTENA).filter(F.col("year") == year)
    na_bronze, na_prata, na_quarentena = bronze.count(), prata.count(), quarentena.count()
    sem_medidas = na_bronze - na_prata - na_quarentena
    duplicadas = prata.groupBy("station_code", "observed_at_utc").count().filter("count > 1").count()
    ausentes = bronze.agg(*[F.sum(F.when(sem_medida(f"c{i:02d}"), 1).otherwise(0)).alias(name)
                            for i, name in zip(range(2, 19), MEASURE_COLUMNS)]).first()
    nulos = prata.unionByName(quarentena.drop("reasons")).agg(*[F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias(name)
                        for name in MEASURE_COLUMNS]).first()
    # A row without a measure has every measure missing, so each measure (except radiation, which also nulls the excess) closes the count.
    contas = all(ausentes[n] == nulos[n] + sem_medidas for n in MEASURE_COLUMNS if n != "radiation_kj_m2")
    ok = contas and duplicadas == 0
    print(f"{year}: bronze {na_bronze}, silver {na_prata}, without measure {sem_medidas}, quarantine {na_quarentena}, "
          f"radiation nulled {anuladas}, duplicated {duplicadas}, measure counts {'OK' if contas else 'DIFFERENT'}")
    return ok


def main() -> None:
    gravar_estacoes()
    resultados = [conferir_estacoes()]
    criar_tabela_medicao()
    for year in YEARS or sorted(r.year for r in spark.table(BRONZE).select("year").distinct().collect()):
        resultados.append(conferir_ano(year, load_year(year)))
    print(f"\nsilver.measurement: {spark.table(MEDICAO).count()} rows")
    if not all(resultados):
        raise SystemExit("silver does not match bronze at some point")


if __name__ == "__main__":
    main()
