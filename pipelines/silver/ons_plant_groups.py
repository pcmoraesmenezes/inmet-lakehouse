"""Explora como ligar a geração eólica e solar sem CEG: conjuntos de usinas e linhas fora de conjunto."""
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

RAW = Path("/Volumes/workspace/inmet/raw/ons")
GERACAO = "workspace.silver.ons_generation"

spark = SparkSession.builder.getOrCreate()


def relacao():
    registros = (RAW / "manifest_cadastro.jsonl").read_text(encoding="utf-8").splitlines()
    df = spark.read.parquet(str(RAW / json.loads(registros[-1])["arquivo"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns])


def chave(coluna: str):
    return F.upper(F.trim(F.col(coluna)))


def preenchido(coluna: str):
    return F.col(coluna).isNotNull() & ~F.trim(coluna).isin("", "-")


def main() -> None:
    rel = relacao()
    print(f"relação: {rel.count()} linhas, colunas {rel.columns}")
    rel.show(8, truncate=False, vertical=True)

    renovavel = spark.table(GERACAO).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
    e_conjunto = F.upper("usina").startswith("CONJ")

    print("sem ceg e fora de conjunto, as maiores:")
    (renovavel.filter(F.col("ceg").isNull() & ~e_conjunto)
     .groupBy("tipo", "usina", "id_ons", "state", "dispatch_mode")
     .agg(F.round(F.sum("generation_mw_avg") / 1e6, 2).alias("twh"), F.min("year").alias("de"), F.max("year").alias("ate"))
     .orderBy(F.desc("twh")).show(70, truncate=False))

    conjuntos = (renovavel.filter(F.col("ceg").isNull() & e_conjunto)
                 .groupBy("tipo", "id_ons", "usina").agg(F.sum("generation_mw_avg").alias("mwh")).cache())
    total = conjuntos.count()
    achados = {}
    for da_geracao in ("id_ons", "usina"):
        for coluna in rel.columns:
            chaves = rel.select(chave(coluna).alias("k")).distinct()
            n = conjuntos.join(chaves, chave(da_geracao) == F.col("k"), "left_semi").count()
            if n:
                achados[(da_geracao, coluna)] = n
    print(f"{total} conjuntos na geração; casam por (campo da geração, coluna da relação): {achados}")
    if not achados or "ceg" not in rel.columns:
        print("sem coluna que case ou sem coluna ceg na relação: a ligação precisa de outro caminho")
        return

    da_geracao, coluna = max(achados, key=achados.get)
    membros = (rel.groupBy(chave(coluna).alias("k"))
               .agg(F.count(F.lit(1)).alias("membros"), F.sum(preenchido("ceg").cast("int")).alias("com_ceg")))
    situacao = (F.when(F.col("membros").isNull(), "fora da relação")
                .when(F.col("com_ceg") == F.col("membros"), "todos os membros com ceg")
                .when(F.col("com_ceg") > 0, "parte dos membros com ceg")
                .otherwise("nenhum membro com ceg"))
    print(f"cobertura ligando {da_geracao} da geração com {coluna} da relação:")
    (conjuntos.join(membros, chave(da_geracao) == F.col("k"), "left")
     .groupBy("tipo", situacao.alias("situacao"))
     .agg(F.count(F.lit(1)).alias("conjuntos"), F.sum("membros").alias("usinas"), F.round(F.sum("mwh") / 1e6, 1).alias("twh"))
     .orderBy("tipo", "situacao").show(truncate=False))


if __name__ == "__main__":
    main()
