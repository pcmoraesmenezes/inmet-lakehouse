"""Checks each lake table against the contract of its layer: columns and types, nulls, key, rules and freshness.

Runs as a notebook. Prints OK or the list of failures per table and ends with the total.
"""
import json
import sys
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession, functions as F

from core.contracts import LAYERS, carregar
from core.transform import MEASURE_COLUMNS

MANIFEST = "/Volumes/workspace/inmet/raw/manifest.jsonl"
ESTACAO_ANO = "workspace.silver.station_year"
DIM_ESTACAO = "workspace.gold.dim_station"

spark = SparkSession.builder.getOrCreate()
anos_manifesto = {json.loads(linha)["year"] for linha in Path(MANIFEST).read_text().splitlines() if linha.strip()}


def conferir(tabela: str, contrato: dict) -> list[str]:
    df = spark.table(tabela)
    falhas = []
    atual = {c.name: c.dataType.simpleString() for c in df.schema}
    esperado = {c["name"]: c["tipo"] for c in contrato["colunas"]}
    if atual != esperado:
        falhas.append(f"columns: only in the table {sorted(atual.keys() - esperado.keys())}, "
                      f"only in the contract {sorted(esperado.keys() - atual.keys())}, "
                      f"tipo diferente {sorted(n for n in atual.keys() & esperado.keys() if atual[n] != esperado[n])}")

    nao_nulas = [c["name"] for c in contrato["colunas"] if not c["nulo"] and c["name"] in atual]
    contagem = df.agg(F.count(F.lit(1)).alias("_linhas"),
                      *[F.count(F.when(F.col(n).isNull(), 1)).alias(n) for n in nao_nulas]).first().asDict()
    falhas += [f"{n}: {contagem[n]} nulos" for n in nao_nulas if contagem[n]]

    if "chave" in contrato:
        repetidas = contagem["_linhas"] - df.select(*contrato["chave"]).distinct().count()
        if repetidas:
            falhas.append(f"key {contrato['chave']}: {repetidas} repeated rows")

    regras = contrato.get("regras", {})
    if regras.get("alguma_medida"):
        vazias = df.filter(~reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in MEASURE_COLUMNS])).count()
        if vazias:
            falhas.append(f"{vazias} rows without any measure")
    if "radiacao_max_kjm2" in regras:
        acima = df.filter(F.col("radiation_kj_m2") > regras["radiacao_max_kjm2"]).count()
        if acima:
            falhas.append(f"{acima} radiation values above {regras['radiacao_max_kjm2']}")
    if regras.get("so_estacao_ano_em_uf"):
        fora = spark.table(ESTACAO_ANO).filter(~F.col("in_state")).select("station_code", "year")
        na_ouro = (df.join(spark.table(DIM_ESTACAO).select("station_sk", "station_code"), "station_sk")
                   .join(fora, ["station_code", "year"]).count())
        if na_ouro:
            falhas.append(f"{na_ouro} station-year rows outside their state")

    if contrato.get("frescor") == "anos_do_manifesto":
        anos = {linha.year for linha in df.select("year").distinct().collect()}
        if anos != anos_manifesto:
            falhas.append(f"frescor: faltam {sorted(anos_manifesto - anos)}, sobram {sorted(anos - anos_manifesto)}")
    return falhas


total = 0
for camada in LAYERS:
    for tabela, contrato in carregar(camada).items():
        falhas = conferir(tabela, contrato)
        total += len(falhas)
        print(f"{camada} {tabela}: {'OK' if not falhas else 'FALHA'}")
        for falha in falhas:
            print(f"   {falha}")
print(f"{total} failure(s) against the contracts; manifest years: {sorted(anos_manifesto)}")
