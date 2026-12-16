"""Bronze do ONS: toda linha de geração por usina como texto, e o perfil do que veio."""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.manifest import latest_by_url

RAW = Path("/Volumes/workspace/inmet/raw/ons")
TABELA = "workspace.bronze.ons_generation"

spark = SparkSession.builder.getOrCreate()
# din_instante vira texto aqui: outro fuso de sessao deslocaria a hora gravada na origem.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def manifesto() -> list[dict]:
    linhas = (RAW / "manifest.jsonl").read_text(encoding="utf-8").splitlines()
    return latest_by_url([json.loads(linha) for linha in linhas])


def como_texto(registro: dict, tipos: dict[str, list[str]]):
    df = spark.read.parquet(str(RAW / registro["arquivo"]))
    tipos.setdefault(", ".join(f"{name} {tipo}" for name, tipo in df.dtypes), []).append(registro["url"].rsplit("/", 1)[1])
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns],
                     F.lit(registro["year"]).alias("year"), F.lit(registro["sha256"]).alias("sha256"))


def load_year(year: int, registros: list[dict], tipos: dict) -> bool:
    # Cada arquivo vira texto antes de juntar: a mesma coluna muda de tipo entre um arquivo e outro.
    partes = [como_texto(r, tipos) for r in registros]
    df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)
    esperado = sum(parte.count() for parte in partes)
    escrita = df.write.format("delta").option("mergeSchema", "true")
    if spark.catalog.tableExists(TABELA):
        escrita.mode("overwrite").option("replaceWhere", f"year = {year}").saveAsTable(TABELA)
    else:
        escrita.partitionBy("year").saveAsTable(TABELA)
    gravado = spark.table(TABELA).filter(F.col("year") == year).count()
    print(f"{year}: {gravado} linhas gravadas, {esperado} nos {len(registros)} arquivos, "
          f"{'OK' if gravado == esperado else 'DIVERGE'}")
    return gravado == esperado


def perfil() -> None:
    t = spark.table(TABELA)
    vazio = lambda c: F.col(c).isNull() | (F.trim(c) == "")
    numero = F.expr("try_cast(val_geracao AS double)")
    print("\npor year:")
    (t.groupBy("year").agg(
        F.count(F.lit(1)).alias("linhas"),
        F.sum((F.col("ceg") == "-").cast("int")).alias("ceg_traco"),
        F.sum(vazio("ceg").cast("int")).alias("ceg_vazio"),
        F.sum(vazio("val_geracao").cast("int")).alias("geracao_vazia"),
        F.sum((~vazio("val_geracao") & numero.isNull()).cast("int")).alias("geracao_nao_numero"),
        F.sum((numero < 0).cast("int")).alias("geracao_negativa"),
        F.min("din_instante").alias("de"), F.max("din_instante").alias("ate"))
     .orderBy("year").show(truncate=False))
    print("por tipo de usina:")
    (t.groupBy("nom_tipousina").agg(F.count(F.lit(1)).alias("linhas"), F.countDistinct("ceg").alias("cegs"),
                                    F.sum((F.col("ceg") == "-").cast("int")).alias("ceg_traco"), F.max(numero).alias("maximo_mwmed"))
     .orderBy(F.desc("linhas")).show(truncate=False))
    repetidas = t.groupBy("id_ons", "nom_usina", "ceg", "din_instante").count().filter("count > 1").count()
    print(f"usina e hora repetidas: {repetidas}")
    # O pico solar diz o fuso: perto de 12 h é hora de Brasília, perto de 15 h é UTC.
    print("geração solar média por hora de din_instante:")
    (t.filter(F.col("nom_tipousina").rlike("(?i)fotov|solar"))
     .groupBy(F.hour(F.expr("try_cast(din_instante AS timestamp)")).alias("hora")).agg(F.round(F.avg(numero), 2).alias("mwmed"))
     .orderBy("hora").show(24))


def main() -> None:
    registros, tipos = manifesto(), {}
    anos = sorted({r["year"] for r in registros})
    resultados = [load_year(a, [r for r in registros if r["year"] == a], tipos) for a in anos]
    print("\ntipos de coluna por arquivo:")
    for assinatura, arquivos in tipos.items():
        print(f"{len(arquivos)} arquivo(s), como {arquivos[0]}: {assinatura}")
    perfil()
    if not all(resultados):
        raise SystemExit("a bronze do ONS diverge dos arquivos em algum ano")


if __name__ == "__main__":
    main()
