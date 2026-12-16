"""Injects the 8 faults into a copy of three real stations and checks each is detected and never reaches gold.

Runs the real pipeline pointed at the test schema; the production tables are not touched.
"""
import hashlib
import importlib.util
import shutil
import sys
import zipfile
from collections import defaultdict
from pathlib import Path

FOLDER = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(FOLDER.parent))

from pyspark.sql import SparkSession

from core import intake
from drills import faults
from ingest import extract_zip

SCHEMA = "workspace.drill_faults"
VOLUME = Path("/Volumes/workspace/inmet/raw")
RAW_TESTE = VOLUME / "falhas"
ANO = 2024
ESTACOES = ("A502", "A505", "A507")

spark = SparkSession.builder.getOrCreate()
spec = importlib.util.spec_from_file_location("incremental", FOLDER.parent / "pipelines/jobs/incremental.py")
incremental = importlib.util.module_from_spec(spec)
spec.loader.exec_module(incremental)


def etapas_de_teste(rotulo: str) -> tuple:
    bronze, prata, ouro = incremental.etapas()
    bronze.RAW, bronze.CSV_DIR, bronze.TABELA = str(RAW_TESTE), f"{RAW_TESTE}/csv_{rotulo}", f"{SCHEMA}.bronze"
    prata.BRONZE, prata.ESTACAO = bronze.TABELA, f"{SCHEMA}.station_year"
    prata.MEDICAO, prata.QUARENTENA = f"{SCHEMA}.measurement", f"{SCHEMA}.quarantine"
    ouro.ESTACAO_ANO, ouro.MEDICAO = prata.ESTACAO, prata.MEDICAO
    ouro.DIM_ESTACAO, ouro.DIM_DATA = f"{SCHEMA}.dim_station", f"{SCHEMA}.dim_date"
    ouro.DIM_HORA, ouro.FATO = f"{SCHEMA}.dim_hour", f"{SCHEMA}.fact"
    return bronze, prata, ouro


def amostra() -> dict[str, bytes]:
    registro = extract_zip.read_manifest(VOLUME)[ANO]
    return {name: conteudo for name, conteudo in intake.read_zip(VOLUME / registro["arquivo"])
            if "_MG_" in name and name.split("_")[3] in ESTACOES}


def entregar(arquivos: dict[str, bytes], rotulo: str) -> None:
    # The volume rejects the random writes a zip needs: build it on local disk and copy it.
    local = Path(f"/tmp/falhas_{rotulo}.zip")
    with zipfile.ZipFile(local, "w", zipfile.ZIP_DEFLATED) as z:
        for name, conteudo in arquivos.items():
            z.writestr(name, conteudo)
    shutil.copyfile(local, RAW_TESTE / f"{rotulo}.zip")
    registro = {"arquivo": f"{rotulo}.zip", "sha256": hashlib.sha256(local.read_bytes()).hexdigest()}
    incremental.carregar([ANO], {ANO: registro}, defaultdict(float), etapas_de_teste(rotulo))


def na_ouro():
    return spark.sql(f"SELECT count(*) AS linhas, round(sum(air_temp_c), 1) AS temperatura, "
                     f"round(sum(wind_speed_ms), 1) AS vento, max(air_temp_c) AS maxima, "
                     f"(SELECT round(sum(alt), 2) FROM {SCHEMA}.dim_station) AS altitude FROM {SCHEMA}.fact").first()


def main() -> None:
    spark.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    spark.sql(f"CREATE SCHEMA {SCHEMA}")
    shutil.rmtree(RAW_TESTE, ignore_errors=True)
    RAW_TESTE.mkdir()
    bons = amostra()
    entregar(bons, "base")
    base = na_ouro()
    resultado = []
    for falha in faults.FAULTS:
        name, como = falha.__name__, ""
        try:
            entregar(falha(bons), name)
        except intake.IntakeRejected as e:
            como = f"year rejected: {e}"
        else:
            reasons = spark.sql(f"SELECT reasons FROM {SCHEMA}.quarantine").collect()
            if reasons:
                como = f"quarentena: {sorted({m.reasons for m in reasons})}"
        agora = na_ouro()
        if name == "out_of_range_value":
            limpa = agora.linhas == base.linhas - 1 and agora.maxima <= 60
        else:
            limpa = agora == base
        resultado.append((name, bool(como), limpa))
        print(f"\n{name}: {como or 'NOT DETECTED'} | gold {'without the fault' if limpa else 'CONTAMINATED'}\n")
    detectadas, limpas = sum(d for _, d, _ in resultado), sum(l for _, _, l in resultado)
    print(f"{detectadas} of {len(resultado)} detected, {len(resultado) - limpas} reached gold")
    if detectadas < len(resultado) or limpas < len(resultado):
        raise SystemExit("alguma falha passou")


if __name__ == "__main__":
    main()
