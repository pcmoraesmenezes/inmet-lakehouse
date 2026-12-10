"""Grava a ligação entre a geração eólica e solar e o local das usinas, e mede quanto da energia ela cobre."""
import json
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from analise import geo
from etl import usinas
from etl.dimensao import nativo

RAW = Path("/Volumes/workspace/inmet/raw")
GERACAO = "workspace.inmet.silver_ons_geracao"
SIGA = "workspace.inmet.bronze_siga"
TABELA = "workspace.inmet.silver_ons_usina_local"
ESQUEMA = ("unidade string, origem string, ceg string, nucleo_ceg bigint, inicio date, fim date, nome_siga string, "
           "uf_siga string, lat double, lon double, potencia_kw double, tem_coordenada boolean, dentro_da_uf boolean")

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def geracao_por_mes() -> pd.DataFrame:
    df = (spark.table(GERACAO).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
          .groupBy("tipo", "id_ons", "ceg", F.upper("usina").startswith("CONJ").alias("conjunto"),
                   F.trunc("data_hora_local", "month").alias("mes"))
          .agg(F.sum("geracao_mwmed").alias("mwh"))).toPandas()
    df["ceg"] = df.ceg.str.strip()
    return df


def relacao() -> pd.DataFrame:
    linhas = (RAW / "ons/manifest_cadastro.jsonl").read_text(encoding="utf-8").splitlines()
    df = spark.read.parquet(str(RAW / "ons" / json.loads(linhas[-1])["arquivo"]))
    return df.select(*[F.col(c).cast("string").alias(c) for c in df.columns]).toPandas()


def gravar(ligados: pd.DataFrame) -> None:
    quadro = ligados.assign(inicio=ligados.inicio.dt.date, fim=ligados.fim.dt.date)
    colunas = [parte.split()[0] for parte in ESQUEMA.split(", ")]
    linhas = [tuple(None if v is pd.NaT or v is pd.NA else nativo(v) for v in r)
              for r in quadro[colunas].itertuples(index=False)]
    (spark.createDataFrame(linhas, schema=ESQUEMA).write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(TABELA))


def main() -> None:
    geracao = geracao_por_mes()
    cadastro = usinas.cadastro(spark.table(SIGA).toPandas(), geo.carregar_contornos())
    ligados = usinas.vinculos(geracao, relacao()).merge(cadastro, on="nucleo_ceg", how="left")
    for coluna in ("tem_coordenada", "dentro_da_uf"):
        ligados[coluna] = ligados[coluna].fillna(False).astype(bool)
    gravar(ligados)

    distintas = ligados.drop_duplicates("nucleo_ceg")
    print(f"{len(ligados)} vínculos, {len(distintas)} usinas: {int(distintas.tem_coordenada.sum())} com coordenada, "
          f"{int(distintas.dentro_da_uf.sum())} dentro do estado declarado")
    fora = distintas[distintas.tem_coordenada & ~distintas.dentro_da_uf]
    print(fora[["nome_siga", "uf_siga", "lat", "lon"]].head(15).to_string(index=False))

    meses = usinas.situacao_por_mes(geracao, ligados)
    energia = meses.groupby(["tipo", "situacao"]).mwh.sum() / 1e6
    quadro = pd.DataFrame({"twh": energia.round(1), "do_tipo_pct": (100 * energia / energia.groupby(level=0).transform("sum")).round(1)})
    print("\nenergia por situação da ligação:")
    print(quadro.to_string())
    print("\nmaior distância ao centro do conjunto, em km:")
    print(usinas.espalhamento_km(ligados).describe(percentiles=[0.5, 0.9, 0.99]).round(1).to_string())


if __name__ == "__main__":
    main()
