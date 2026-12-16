"""Bronze of the ONS curtailment: every line as text, per source and year."""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.manifest import latest_by_url

RAW = Path("/Volumes/workspace/inmet/raw/ons_corte")
TABELA = "workspace.bronze.ons_curtailment"

spark = SparkSession.builder.getOrCreate()
# din_instante stays text here: another session time zone would shift the hour written by the source.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def manifesto() -> list[dict]:
    linhas = (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
    return latest_by_url([json.loads(linha) for linha in linhas])


def como_texto(registro: dict):
    df = spark.read.parquet(str(RAW / registro["arquivo"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns], F.lit(registro["fonte"]).alias("fonte"),
                     F.lit(registro["year"]).alias("year"), F.lit(registro["sha256"]).alias("sha256"))


def carregar(fonte: str, year: int, registros: list[dict]) -> bool:
    partes = [como_texto(r) for r in registros]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)
    esperado = sum(parte.count() for parte in partes)
    escrita = df.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(TABELA):
        escrita.mode("overwrite").option("replaceWhere", f"fonte = '{fonte}' AND year = {year}").saveAsTable(TABELA)
    else:
        escrita.partitionBy("fonte", "year").saveAsTable(TABELA)
    gravado = spark.table(TABELA).filter((F.col("fonte") == fonte) & (F.col("year") == year)).count()
    print(f"{fonte} {year}: {gravado} rows written, {esperado} in the {len(registros)} files, "
          f"{'OK' if gravado == esperado else 'DIVERGE'}")
    return gravado == esperado


def main() -> None:
    registros = manifesto()
    partes = sorted({(r["fonte"], r["year"]) for r in registros})
    resultados = [carregar(fonte, year, [r for r in registros if (r["fonte"], r["year"]) == (fonte, year)])
                  for fonte, year in partes]
    print("\nrestriction reason, in rows:")
    spark.table(TABELA).groupBy("fonte", "cod_razaorestricao").count().orderBy("fonte", "cod_razaorestricao").show()
    if not all(resultados):
        raise SystemExit("the curtailment bronze differs from the files")


if __name__ == "__main__":
    main()
