"""Grava a ligação entre a geração eólica e solar e o local das usinas, e mede quanto da energia ela cobre."""
import json
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path.cwd().parents[1]
sys.path.insert(0, str(RAIZ))

import pandas as pd
from pyspark.sql import SparkSession, functions as F

from core import geo
from core import plants
from core.dimension import nativo

RAW = Path("/Volumes/workspace/inmet/raw")
GERACAO = "workspace.silver.ons_generation"
SIGA = "workspace.bronze.siga_plants"
TABELA = "workspace.silver.ons_plant_location"
ESQUEMA = ("unidade string, origem string, ceg string, ceg_core bigint, inicio date, fim date, siga_name string, "
           "siga_state string, lat double, lon double, capacity_kw double, has_coordinates boolean, inside_state boolean")

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def geracao_por_mes() -> pd.DataFrame:
    df = (spark.table(GERACAO).filter(F.col("tipo").isin("EOLIELÉTRICA", "FOTOVOLTAICA"))
          .groupBy("tipo", "id_ons", "ceg", F.upper("usina").startswith("CONJ").alias("conjunto"),
                   F.trunc("observed_at_local", "month").alias("mes"))
          .agg(F.sum("generation_mw_avg").alias("mwh"))).toPandas()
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
    cadastro = plants.cadastro(spark.table(SIGA).toPandas(), geo.carregar_contornos())
    ligados = plants.vinculos(geracao, relacao()).merge(cadastro, on="ceg_core", how="left")
    for coluna in ("has_coordinates", "inside_state"):
        ligados[coluna] = ligados[coluna].eq(True)
    gravar(ligados)

    distintas = ligados.drop_duplicates("ceg_core")
    print(f"{len(ligados)} vínculos, {len(distintas)} usinas: {int(distintas.has_coordinates.sum())} com coordenada, "
          f"{int(distintas.inside_state.sum())} dentro do estado declarado")
    fora = distintas[distintas.has_coordinates & ~distintas.inside_state]
    print(fora[["siga_name", "siga_state", "lat", "lon"]].head(15).to_string(index=False))

    meses = plants.situacao_por_mes(geracao, ligados)
    energia = meses.groupby(["tipo", "situacao"]).mwh.sum() / 1e6
    quadro = pd.DataFrame({"twh": energia.round(1), "do_tipo_pct": (100 * energia / energia.groupby(level=0).transform("sum")).round(1)})
    print("\nenergia por situação da ligação:")
    print(quadro.to_string())
    print("\nmaior distância ao centro do conjunto, em km:")
    print(plants.espalhamento_km(ligados).describe(percentiles=[0.5, 0.9, 0.99]).round(1).to_string())


if __name__ == "__main__":
    main()
