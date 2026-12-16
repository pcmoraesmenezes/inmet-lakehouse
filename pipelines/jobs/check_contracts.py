"""Confere cada tabela do lake contra o contrato da camada: colunas e tipos, nulos, chave, regras e frescor.

Roda como notebook. Imprime OK ou a lista de falhas por tabela e termina com o total.
"""
import json
import sys
from functools import reduce
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession, functions as F

from core.contracts import CAMADAS, carregar
from core.transform import COLUNAS_MEDIDA

MANIFESTO = "/Volumes/workspace/inmet/raw/manifest.jsonl"
ESTACAO_ANO = "workspace.inmet.silver_estacao_ano"
DIM_ESTACAO = "workspace.inmet.gold_dim_estacao"

spark = SparkSession.builder.getOrCreate()
anos_manifesto = {json.loads(linha)["ano"] for linha in Path(MANIFESTO).read_text().splitlines() if linha.strip()}


def conferir(tabela: str, contrato: dict) -> list[str]:
    df = spark.table(tabela)
    falhas = []
    atual = {c.name: c.dataType.simpleString() for c in df.schema}
    esperado = {c["nome"]: c["tipo"] for c in contrato["colunas"]}
    if atual != esperado:
        falhas.append(f"colunas: só na tabela {sorted(atual.keys() - esperado.keys())}, "
                      f"só no contrato {sorted(esperado.keys() - atual.keys())}, "
                      f"tipo diferente {sorted(n for n in atual.keys() & esperado.keys() if atual[n] != esperado[n])}")

    nao_nulas = [c["nome"] for c in contrato["colunas"] if not c["nulo"] and c["nome"] in atual]
    contagem = df.agg(F.count(F.lit(1)).alias("_linhas"),
                      *[F.count(F.when(F.col(n).isNull(), 1)).alias(n) for n in nao_nulas]).first().asDict()
    falhas += [f"{n}: {contagem[n]} nulos" for n in nao_nulas if contagem[n]]

    if "chave" in contrato:
        repetidas = contagem["_linhas"] - df.select(*contrato["chave"]).distinct().count()
        if repetidas:
            falhas.append(f"chave {contrato['chave']}: {repetidas} linhas repetidas")

    regras = contrato.get("regras", {})
    if regras.get("alguma_medida"):
        vazias = df.filter(~reduce(lambda a, b: a | b, [F.col(c).isNotNull() for c in COLUNAS_MEDIDA])).count()
        if vazias:
            falhas.append(f"{vazias} linhas sem nenhuma medida")
    if "radiacao_max_kjm2" in regras:
        acima = df.filter(F.col("radiacao_kjm2") > regras["radiacao_max_kjm2"]).count()
        if acima:
            falhas.append(f"{acima} radiações acima de {regras['radiacao_max_kjm2']}")
    if regras.get("so_estacao_ano_em_uf"):
        fora = spark.table(ESTACAO_ANO).filter(~F.col("em_uf")).select("cod", "ano")
        na_ouro = (df.join(spark.table(DIM_ESTACAO).select("estacao_sk", "cod"), "estacao_sk")
                   .join(fora, ["cod", "ano"]).count())
        if na_ouro:
            falhas.append(f"{na_ouro} linhas de estação-ano fora da UF")

    if contrato.get("frescor") == "anos_do_manifesto":
        anos = {linha.ano for linha in df.select("ano").distinct().collect()}
        if anos != anos_manifesto:
            falhas.append(f"frescor: faltam {sorted(anos_manifesto - anos)}, sobram {sorted(anos - anos_manifesto)}")
    return falhas


total = 0
for camada in CAMADAS:
    for tabela, contrato in carregar(camada).items():
        falhas = conferir(tabela, contrato)
        total += len(falhas)
        print(f"{camada} {tabela}: {'OK' if not falhas else 'FALHA'}")
        for falha in falhas:
            print(f"   {falha}")
print(f"{total} falha(s) contra os contratos; anos do manifesto: {sorted(anos_manifesto)}")
