"""Bronze do corte de geração do ONS: toda linha como texto, por fonte e ano."""
import json
import sys
from functools import reduce
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession, functions as F

from core.manifest import ultimos_por_url

RAW = Path("/Volumes/workspace/inmet/raw/ons_corte")
TABELA = "workspace.bronze.ons_curtailment"

spark = SparkSession.builder.getOrCreate()
# din_instante vira texto aqui: outro fuso de sessao deslocaria a hora gravada na origem.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def manifesto() -> list[dict]:
    linhas = (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
    return ultimos_por_url([json.loads(linha) for linha in linhas])


def como_texto(registro: dict):
    df = spark.read.parquet(str(RAW / registro["arquivo"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns], F.lit(registro["fonte"]).alias("fonte"),
                     F.lit(registro["ano"]).alias("ano"), F.lit(registro["sha256"]).alias("sha256"))


def carregar(fonte: str, ano: int, registros: list[dict]) -> bool:
    partes = [como_texto(r) for r in registros]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)
    esperado = sum(parte.count() for parte in partes)
    escrita = df.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(TABELA):
        escrita.mode("overwrite").option("replaceWhere", f"fonte = '{fonte}' AND ano = {ano}").saveAsTable(TABELA)
    else:
        escrita.partitionBy("fonte", "ano").saveAsTable(TABELA)
    gravado = spark.table(TABELA).filter((F.col("fonte") == fonte) & (F.col("ano") == ano)).count()
    print(f"{fonte} {ano}: {gravado} linhas gravadas, {esperado} nos {len(registros)} arquivos, "
          f"{'OK' if gravado == esperado else 'DIVERGE'}")
    return gravado == esperado


def main() -> None:
    registros = manifesto()
    partes = sorted({(r["fonte"], r["ano"]) for r in registros})
    resultados = [carregar(fonte, ano, [r for r in registros if (r["fonte"], r["ano"]) == (fonte, ano)])
                  for fonte, ano in partes]
    print("\nrazão da restrição, em linhas:")
    spark.table(TABELA).groupBy("fonte", "cod_razaorestricao").count().orderBy("fonte", "cod_razaorestricao").show()
    if not all(resultados):
        raise SystemExit("a bronze do corte diverge dos arquivos")


if __name__ == "__main__":
    main()
