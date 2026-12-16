"""Prata do corte de geração: uma linha por usina ou conjunto e meia hora, com número no lugar do texto."""
from pyspark.sql import SparkSession, functions as F

BRONZE = "workspace.bronze.ons_curtailment"
PRATA = "workspace.silver.ons_curtailment"
# A origem escreve traço quando a linha não tem um CEG próprio.
SEM_CEG = "-"
# Cada linha vale meia hora, então a potência média em MW vale metade disso em MWh.
HORAS_POR_LINHA = 0.5
TOLERANCIA_MW = 0.01

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def numero(coluna: str):
    return F.expr(f"try_cast({coluna} AS double)")


def preenchido(coluna: str):
    return F.when(F.trim(coluna) != "", F.trim(coluna))


def preparar(fonte: str, year: int):
    # A hora fica como o ONS publica, no horário de Brasília.
    return spark.table(BRONZE).filter((F.col("fonte") == fonte) & (F.col("year") == year)).select(
        "fonte",
        F.col("din_instante").cast("timestamp").alias("observed_at_local"),
        F.col("id_subsistema").alias("subsystem_id"), F.col("id_estado").alias("state"), F.col("nom_usina").alias("usina"), "id_ons",
        F.when(F.trim("ceg") != SEM_CEG, F.col("ceg")).alias("ceg"),
        numero("val_geracao").alias("generation_mw_avg"),
        numero("val_geracaolimitada").alias("limit_mw_avg"),
        numero("val_geracaoreferencia").alias("reference_mw_avg"),
        numero("val_geracaonaorealizadaapurada").alias("curtailed_mw_avg"),
        preenchido("cod_razaorestricao").alias("razao"),
        preenchido("cod_origemrestricao").alias("origem"),
        F.expr("try_cast(num_minutos_restricao AS int)").alias("restriction_minutes"),
        "year")


def carregar(fonte: str, year: int) -> None:
    quadro = preparar(fonte, year)
    colunas = ", ".join(f"{name} {tipo}" for name, tipo in quadro.dtypes)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {PRATA} ({colunas}) USING DELTA PARTITIONED BY (fonte, year)")
    (quadro.write.format("delta").mode("overwrite")
     .option("replaceWhere", f"fonte = '{fonte}' AND year = {year}").saveAsTable(PRATA))


def conferir(fonte: str, year: int) -> bool:
    recorte = (F.col("fonte") == fonte) & (F.col("year") == year)

    def informados(coluna: str):
        return F.count(preenchido(coluna))

    bronze = spark.table(BRONZE).filter(recorte).agg(
        F.count(F.lit(1)), informados("val_geracao"), informados("val_geracaolimitada"),
        informados("val_geracaoreferencia"), informados("val_geracaonaorealizadaapurada")).first()
    tabela = spark.table(PRATA).filter(recorte)
    prata = tabela.agg(
        F.count(F.lit(1)), F.count("generation_mw_avg"), F.count("limit_mw_avg"),
        F.count("reference_mw_avg"), F.count("curtailed_mw_avg")).first()
    fora_da_meia_hora = tabela.filter(
        F.col("observed_at_local").isNull() | ~F.minute("observed_at_local").isin(0, 30)).count()
    repetidas = tabela.groupBy("id_ons", "usina", "ceg", "observed_at_local").count().filter("count > 1").count()
    ok = tuple(bronze) == tuple(prata) and fora_da_meia_hora == 0 and repetidas == 0
    print(f"{fonte} {year}: {prata[0]} linhas, {prata[2]} com limite, {fora_da_meia_hora} fora da meia hora, "
          f"{repetidas} repetidas, {'OK' if ok else 'DIVERGE'}")
    return ok


def regras_do_campo() -> None:
    """Mede se razão e energia frustrada se comportam como o dicionário do ONS descreve."""
    limitada = F.col("limit_mw_avg").isNotNull()
    pela_conta = F.greatest(F.col("reference_mw_avg") - F.col("generation_mw_avg"), F.lit(0.0))

    def quantas(condicao):
        return F.sum(F.when(condicao, 1).otherwise(0))

    print("\nlinhas que fogem do dicionário:")
    (spark.table(PRATA).groupBy("fonte", "year").agg(
        quantas(limitada & F.col("razao").isNull()).alias("limite_sem_razao"),
        quantas(~limitada & F.col("razao").isNotNull()).alias("razao_sem_limite"),
        quantas(limitada & (F.abs(F.col("curtailed_mw_avg") - pela_conta) > TOLERANCIA_MW)).alias("frustrada_diferente"),
        quantas(limitada & (F.col("reference_mw_avg") < F.col("generation_mw_avg"))).alias("gerou_acima_da_referencia"))
     .orderBy("fonte", "year").show())


def energia_frustrada() -> None:
    print("energia frustrada em TWh, por razão:")
    (spark.table(PRATA).filter(F.col("limit_mw_avg").isNotNull())
     .groupBy("fonte", "year").pivot("razao")
     .agg(F.round(F.sum("curtailed_mw_avg") * HORAS_POR_LINHA / 1e6, 2))
     .orderBy("fonte", "year").show())


def main() -> None:
    partes = sorted((r.fonte, r.year) for r in spark.table(BRONZE).select("fonte", "year").distinct().collect())
    resultados = []
    for fonte, year in partes:
        carregar(fonte, year)
        resultados.append(conferir(fonte, year))
    regras_do_campo()
    energia_frustrada()
    if not all(resultados):
        raise SystemExit("a prata do corte não fecha com a bronze")


if __name__ == "__main__":
    main()
