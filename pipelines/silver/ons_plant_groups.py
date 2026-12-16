"""Explores how to link wind and solar generation without CEG: plant groups and rows outside a group."""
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
    print(f"relationship: {rel.count()} rows, columns {rel.columns}")
    rel.show(8, truncate=False, vertical=True)

    renovavel = spark.table(GERACAO).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
    e_conjunto = F.upper("usina").startswith("CONJ")

    print("without CEG and outside a group, the largest:")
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
    print(f"{total} groups in generation; matching by (generation field, relationship column): {achados}")
    if not achados or "ceg" not in rel.columns:
        print("no matching column or no CEG column in the relationship: the link needs another way")
        return

    da_geracao, coluna = max(achados, key=achados.get)
    membros = (rel.groupBy(chave(coluna).alias("k"))
               .agg(F.count(F.lit(1)).alias("membros"), F.sum(preenchido("ceg").cast("int")).alias("com_ceg")))
    situacao = (F.when(F.col("membros").isNull(), "outside the relationship")
                .when(F.col("com_ceg") == F.col("membros"), "all members with CEG")
                .when(F.col("com_ceg") > 0, "some members with CEG")
                .otherwise("no member with CEG"))
    print(f"coverage linking {da_geracao} of generation with {coluna} of the relationship:")
    (conjuntos.join(membros, chave(da_geracao) == F.col("k"), "left")
     .groupBy("tipo", situacao.alias("situacao"))
     .agg(F.count(F.lit(1)).alias("conjuntos"), F.sum("membros").alias("usinas"), F.round(F.sum("mwh") / 1e6, 1).alias("twh"))
     .orderBy("tipo", "situacao").show(truncate=False))


if __name__ == "__main__":
    main()
