"""Prata: tipa e conforma a bronze em station_year e measurement, contando tudo o que descarta."""
import sys
from datetime import date, datetime
from functools import reduce
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(RAIZ))

import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType,
                               StructField, StructType)

from core import geo
from core.source_files import COD_NOME_DO_ARQUIVO
from core.quality import FRACAO_MAXIMA_EM_QUARENTENA, REGRAS
from core.transform import COLUNAS_MEDIDA, FORMATOS_FUNDACAO, escolher_formato

BRONZE = "workspace.bronze.inmet_lines"
ESTACAO = "workspace.silver.station_year"
MEDICAO = "workspace.silver.measurement"
QUARENTENA = "workspace.silver.quarantine"
# Maximo de radiacao que chega ao topo da atmosfera em uma hora: 1361 W/m2 por 3600 s. Acima disso so a medida
# e anulada, e o resto da linha segue.
LIMITE_RADIACAO_KJM2 = 5000
# None reprocessa todos os anos da bronze; numa reentrega, só o ano entregue.
ANOS = None
LINHA_DE_DADO = F.col("c00").rlike(r"^\d{4}[-/]\d{2}[-/]\d{2}$")
ESQUEMA_ESTACAO = StructType([
    StructField("cod", StringType()), StructField("nome", StringType()), StructField("uf", StringType()),
    StructField("regiao", StringType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("alt", DoubleType()), StructField("founded_on", DateType()), StructField("in_state", BooleanType()),
    StructField("ano", IntegerType()), StructField("arquivo", StringType()),
])

spark = SparkSession.builder.getOrCreate()
# Hora do arquivo e UTC: com outro fuso de sessao o timestamp guardado deslocaria.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def numero(coluna: str) -> str:
    return f"try_cast(nullif(nullif(regexp_replace({coluna}, ',', '.'), '-9999'), '') AS double)"


def sem_medida(coluna: str):
    return F.coalesce(F.col(coluna), F.lit("")).isin("", "-9999")


def data_de_fundacao(texto: str | None) -> date | None:
    try:
        return datetime.strptime(texto, escolher_formato(texto, FORMATOS_FUNDACAO)).date()
    except (TypeError, ValueError):
        return None


def nativo(valor):
    valor = valor.item() if hasattr(valor, "item") else valor
    return None if valor is None or (isinstance(valor, float) and valor != valor) else valor


def estacao_ano() -> pd.DataFrame:
    def do_cabecalho(prefixo: str, nome: str):
        return F.max(F.when(F.col("c00").startswith(prefixo), F.col("c01"))).alias(nome)

    df = (spark.table(BRONZE).filter(~LINHA_DE_DADO).groupBy("arquivo", "ano")
          .agg(do_cabecalho("REGI", "regiao"), do_cabecalho("UF", "uf"), do_cabecalho("LATITUDE", "lat"),
               do_cabecalho("LONGITUDE", "lon"), do_cabecalho("ALTITUDE", "alt"),
               do_cabecalho("DATA DE FUNDA", "fundacao"))
          .toPandas())
    for coluna in ("lat", "lon", "alt"):
        df[coluna] = pd.to_numeric(df[coluna].str.replace(",", "."), errors="coerce")
    contornos = geo.carregar_contornos()
    df["founded_on"] = df.fundacao.map(data_de_fundacao)
    df["in_state"] = [bool(pd.notna(la) and pd.notna(lo) and uf in contornos and geo.na_uf(lo, la, contornos[uf]))
                   for la, lo, uf in zip(df.lat, df.lon, df.uf)]
    df = df.join(df.arquivo.str.extract(COD_NOME_DO_ARQUIVO))
    return df[["cod", "nome", "uf", "regiao", "lat", "lon", "alt", "founded_on", "in_state", "ano", "arquivo"]]


def gravar_estacoes() -> None:
    linhas = [tuple(nativo(v) for v in r) for r in estacao_ano().itertuples(index=False)]
    (spark.createDataFrame(linhas, schema=ESQUEMA_ESTACAO).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(ESTACAO))


def conferir_estacoes() -> bool:
    tabela = spark.table(ESTACAO)
    arquivos = spark.table(BRONZE).select("arquivo").distinct().count()
    n, sem_fundacao = tabela.count(), tabela.filter(F.col("founded_on").isNull()).count()
    fora = tabela.filter(~F.col("in_state")).select("cod", "nome", "uf", "ano", "lat", "lon").orderBy("cod", "ano")
    ok = n == arquivos and sem_fundacao == 0
    print(f"estacao_ano: {n} linhas para {arquivos} arquivos, {sem_fundacao} sem data de fundacao, "
          f"{fora.count()} linhas com in_state falso, {'OK' if ok else 'DIVERGE'}")
    fora.show(50, truncate=False)
    return ok


def criar_tabela_medicao() -> None:
    medidas = ", ".join(f"{c} DOUBLE" for c in COLUNAS_MEDIDA)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {MEDICAO} "
              f"(cod STRING, observed_at_utc TIMESTAMP, {medidas}, arquivo STRING, ano INT) USING DELTA")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {QUARENTENA} "
              f"(cod STRING, observed_at_utc TIMESTAMP, {medidas}, arquivo STRING, ano INT, reasons STRING) USING DELTA")
    existentes = {r.key for r in spark.sql(f"SHOW TBLPROPERTIES {MEDICAO}").collect()}
    for nome, regra in REGRAS.items():
        if f"delta.constraints.{nome}".lower() not in existentes:
            spark.sql(f"ALTER TABLE {MEDICAO} ADD CONSTRAINT {nome} CHECK ({regra})")


def preparar(ano: int):
    quando = F.coalesce(
        F.expr("try_to_timestamp(concat(c00, ' ', c01), 'yyyy-MM-dd HH:mm')"),
        F.expr("try_to_timestamp(concat(c00, ' ', substring(c01, 1, 4)), 'yyyy/MM/dd HHmm')"),
    )
    medidas = [F.expr(numero(f"c{i:02d}")).alias(nome) for i, nome in zip(range(2, 19), COLUNAS_MEDIDA)]
    return (spark.table(BRONZE).filter((F.col("ano") == ano) & LINHA_DE_DADO)
            .select(F.regexp_extract("arquivo", r"^INMET_[A-Z]+_[A-Z]{2}_([A-Z]\d+)_", 1).alias("cod"), quando.alias("observed_at_utc"),
                    *medidas, "arquivo", "ano"))


def com_motivos(df):
    """Acrescenta em `reasons` o nome de cada regra que a linha descumpre, vazio quando passa."""
    mesma_linha = Window.partitionBy("cod", "observed_at_utc", *COLUNAS_MEDIDA).orderBy("arquivo")
    mesma_hora = Window.partitionBy("cod", "observed_at_utc")
    marcado = (df.withColumn("copia", F.row_number().over(mesma_linha) > 1)
               # Copia identica sai sozinha; hora com valores diferentes sai inteira, porque nao ha como escolher.
               .withColumn("conflito", F.sum(F.when(~F.col("copia"), 1).otherwise(0)).over(mesma_hora) > 1))
    falhas = [F.when(~F.expr(regra), F.lit(nome)) for nome, regra in REGRAS.items()]
    falhas += [F.when(F.col("copia"), F.lit("linha_repetida")), F.when(F.col("conflito"), F.lit("hora_em_conflito"))]
    return marcado.withColumn("reasons", F.concat_ws(",", *falhas)).drop("copia", "conflito")


def gravar_ano(df, tabela: str, ano: int) -> None:
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"ano = {ano}").saveAsTable(tabela)


def carregar_ano(ano: int) -> int:
    preparado = preparar(ano)
    sem_data = preparado.filter(F.col("observed_at_utc").isNull()).count()
    if sem_data:
        raise ValueError(f"{ano}: {sem_data} linhas sem data e hora legivel")
    anuladas = preparado.filter(F.col("radiation_kj_m2") > LIMITE_RADIACAO_KJM2).count()
    limpo = preparado.withColumn(
        "radiation_kj_m2", F.when(F.col("radiation_kj_m2") > LIMITE_RADIACAO_KJM2, F.lit(None)).otherwise(F.col("radiation_kj_m2")))
    alguma_medida = reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in COLUNAS_MEDIDA])
    marcado = com_motivos(limpo.filter(alguma_medida))
    reprovadas = marcado.filter(F.col("reasons") != "")
    gravar_ano(reprovadas, QUARENTENA, ano)
    na_quarentena, total = spark.table(QUARENTENA).filter(F.col("ano") == ano).count(), marcado.count()
    if na_quarentena > FRACAO_MAXIMA_EM_QUARENTENA * total:
        raise ValueError(f"{ano}: {na_quarentena} de {total} linhas reprovadas, ano nao publicado; ver {QUARENTENA}")
    gravar_ano(marcado.filter(F.col("reasons") == "").drop("reasons"), MEDICAO, ano)
    return anuladas


def conferir_ano(ano: int, anuladas: int) -> bool:
    bronze = spark.table(BRONZE).filter((F.col("ano") == ano) & LINHA_DE_DADO)
    prata = spark.table(MEDICAO).filter(F.col("ano") == ano)
    quarentena = spark.table(QUARENTENA).filter(F.col("ano") == ano)
    na_bronze, na_prata, na_quarentena = bronze.count(), prata.count(), quarentena.count()
    sem_medidas = na_bronze - na_prata - na_quarentena
    duplicadas = prata.groupBy("cod", "observed_at_utc").count().filter("count > 1").count()
    ausentes = bronze.agg(*[F.sum(F.when(sem_medida(f"c{i:02d}"), 1).otherwise(0)).alias(nome)
                            for i, nome in zip(range(2, 19), COLUNAS_MEDIDA)]).first()
    nulos = prata.unionByName(quarentena.drop("reasons")).agg(*[F.sum(F.when(F.col(nome).isNull(), 1).otherwise(0)).alias(nome)
                        for nome in COLUNAS_MEDIDA]).first()
    # Linha sem medida tem todas as medidas ausentes, entao cada medida (fora a radiacao, que tambem anula o excesso) fecha a conta.
    contas = all(ausentes[n] == nulos[n] + sem_medidas for n in COLUNAS_MEDIDA if n != "radiation_kj_m2")
    ok = contas and duplicadas == 0
    print(f"{ano}: bronze {na_bronze}, prata {na_prata}, sem medida {sem_medidas}, quarentena {na_quarentena}, "
          f"radiacao anulada {anuladas}, duplicadas {duplicadas}, contas das medidas {'OK' if contas else 'DIVERGEM'}")
    return ok


def main() -> None:
    gravar_estacoes()
    resultados = [conferir_estacoes()]
    criar_tabela_medicao()
    for ano in ANOS or sorted(r.ano for r in spark.table(BRONZE).select("ano").distinct().collect()):
        resultados.append(conferir_ano(ano, carregar_ano(ano)))
    print(f"\nsilver_medicao: {spark.table(MEDICAO).count()} linhas")
    if not all(resultados):
        raise SystemExit("a prata nao fecha com a bronze em algum ponto")


if __name__ == "__main__":
    main()
