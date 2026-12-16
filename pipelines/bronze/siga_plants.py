"""Bronze do SIGA como texto, e quanto das usinas eólicas e solares do ONS ele localiza."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.source_csv import delta_column_name, formato

RAW = Path("/Volumes/workspace/inmet/raw")
TABELA = "workspace.bronze.siga_plants"
GERACAO = "workspace.silver.ons_generation"
NUCLEO_DO_CEG = r"\.(\d{6})-"

spark = SparkSession.builder.getOrCreate()


def ultimo(manifesto: Path) -> dict:
    return json.loads(manifesto.read_text(encoding="utf-8").splitlines()[-1])


def carregar():
    registro = ultimo(RAW / "aneel/manifest.jsonl")
    caminho = RAW / "aneel" / registro["arquivo"]
    codificacao, separador = formato(caminho.read_bytes())
    df = (spark.read.option("header", True).option("sep", separador).option("encoding", codificacao)
          .option("multiLine", True).option("escape", '"').csv(str(caminho)))
    df = df.toDF(*[delta_column_name(c) for c in df.columns]).withColumn("sha256", F.lit(registro["sha256"]))
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABELA)
    print(f"{codificacao}, separador {separador!r}")
    return spark.table(TABELA)


def cegs_do_ons():
    """CEG das usinas eólicas e solares da geração: os diretos e os dos membros de conjunto."""
    registro = ultimo(RAW / "ons/manifest_cadastro.jsonl")
    rel = spark.read.parquet(str(RAW / "ons" / registro["arquivo"]))
    renovavel = spark.table(GERACAO).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
    conjuntos = renovavel.select(F.upper(F.trim("id_ons")).alias("conjunto")).distinct()
    membros = rel.join(conjuntos, F.upper(F.trim("id_ons_conjunto")) == F.col("conjunto"), "left_semi").select("ceg")
    return (renovavel.select("ceg").union(membros).select(F.upper(F.trim("ceg")).alias("ceg"))
            .filter(F.col("ceg").isNotNull() & ~F.col("ceg").isin("", "-")).distinct().cache())


def main() -> None:
    siga = carregar()
    print(f"{siga.count()} linhas, colunas {siga.columns}")
    siga.show(4, truncate=False, vertical=True)

    alvo = cegs_do_ons()
    total = alvo.count()
    achados = {}
    for coluna in siga.columns:
        texto = F.upper(F.trim(F.col(f"`{coluna}`")))
        n = alvo.join(siga.select(texto.alias("ceg")).distinct(), "ceg", "left_semi").count()
        if n:
            achados[coluna] = n
        if "ceg" in coluna.lower():
            nucleos = siga.select(F.expr(f"try_cast(coalesce(nullif(regexp_extract(`{coluna}`, r'{NUCLEO_DO_CEG}', 1), ''), "
                                         f"`{coluna}`) AS bigint)").alias("nucleo")).distinct()
            por_nucleo = alvo.select(F.regexp_extract("ceg", NUCLEO_DO_CEG, 1).cast("bigint").alias("nucleo"))
            print(f"{coluna}: {por_nucleo.join(nucleos, 'nucleo', 'left_semi').count()} de {total} pelo número do CEG")
    print(f"{total} CEG do ONS; achados por coluna, texto igual: {achados}")

    for coluna in [c for c in siga.columns if "coord" in c.lower()]:
        valor = F.expr(f"try_cast(replace(`{coluna}`, ',', '.') AS double)")
        print(f"{coluna}:")
        siga.agg(F.count(F.lit(1)).alias("linhas"), F.sum(valor.isNull().cast("int")).alias("vazias"),
                 F.sum((valor == 0).cast("int")).alias("zeros"), F.min(valor).alias("minimo"),
                 F.max(valor).alias("maximo")).show()


if __name__ == "__main__":
    main()
