"""Runs bronze, silver and gold only for the years whose zip changed, and records each year in the run log.

Years in FORCAR or passed as arguments are redone even without a change.
"""
import importlib.util
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from types import SimpleNamespace

FOLDER = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(FOLDER.parents[1]))

from pyspark.sql import SparkSession, functions as F

from analysis import expected_bronze_br
from core import intake
from core.incremental import pending_years
from core.quality import RULES
from core.transform import MEASURE_COLUMNS
from ingest import extract_zip

# Years to redo even without a change, besides the ones passed as arguments.
FORCAR: tuple[int, ...] = ()
# Years whose difference to what is published was checked and is valid. It does not waive the file checks.
ACEITAR: tuple[int, ...] = ()
LOG = "workspace.ops.run_log"
ESQUEMA_LOG = ("rodada STRING, year INT, sha256 STRING, linhas BIGINT, status STRING, erro STRING, "
               "duracao_s DOUBLE, registrado_em TIMESTAMP")

spark = SparkSession.builder.getOrCreate()


def etapa(arquivo: str):
    # A new module on each call: the fault test swaps its tables without affecting the job.
    spec = importlib.util.spec_from_file_location(f"etapa_{Path(arquivo).parent.name}", FOLDER.parent / arquivo)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def aprovados() -> dict[int, str]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG} ({ESQUEMA_LOG}) USING DELTA")
    ultimos = spark.sql(f"SELECT year, sha256, status FROM {LOG} "
                        f"QUALIFY row_number() OVER (PARTITION BY year ORDER BY registrado_em DESC) = 1").collect()
    return {r.year: r.sha256 for r in ultimos if r.status == "ok"}


def conferido(ok: bool, o_que: str) -> None:
    if not ok:
        raise RuntimeError(f"conferencia falhou: {o_que}")


def etapas() -> tuple:
    return etapa("bronze/inmet_lines.py"), etapa("silver/measurement.py"), etapa("gold/star_schema.py")


def publicadas(prata, year: int) -> dict:
    if not spark.catalog.tableExists(prata.MEDICAO):
        return {}
    linhas = {r.station_code: r["count"] for r in
              spark.table(prata.MEDICAO).filter(F.col("year") == year).groupBy("station_code").count().collect()}
    nan = float("nan")
    return {r.station_code: SimpleNamespace(lat=nan if r.lat is None else r.lat, lon=nan if r.lon is None else r.lon,
                                   alt=nan if r.alt is None else r.alt, linhas=linhas.get(r.station_code, 0))
            for r in spark.table(prata.ESTACAO).filter(F.col("year") == year).collect()}


def medias_por_ano(df) -> list[dict]:
    # An out of range value goes to quarantine and must not shift the mean.
    medias = [F.avg(F.when(F.expr(RULES[f"faixa_{c}"]), F.col(c))).alias(c) for c in MEASURE_COLUMNS]
    return [r.asDict() for r in df.groupBy("year").agg(*medias).collect()]


def referencia_publicada(prata) -> dict:
    if not spark.catalog.tableExists(prata.MEDICAO):
        return {}
    anos = medias_por_ano(spark.table(prata.MEDICAO))
    return {c: median(valores) for c in MEASURE_COLUMNS if (valores := [a[c] for a in anos if a[c] is not None])}


def recusar(problemas: list[str]) -> None:
    if problemas:
        for problema in problemas:
            print(f"recusado: {problema}")
        raise intake.IntakeRejected(f"{len(problemas)} problem(s) in the delivery; first: {problemas[0]}")


def carregar(anos: list[int], manifesto: dict, duracao: dict[int, float], modulos: tuple, aceitar: tuple = ()) -> None:
    bronze, prata, ouro = modulos

    def cronometrar(year: int, trabalho) -> None:
        inicio = time.monotonic()
        try:
            trabalho()
        finally:
            duracao[year] += time.monotonic() - inicio

    def na_bronze(year: int) -> None:
        por_uf, _ = expected_bronze_br.contar_ano(Path(bronze.RAW) / manifesto[year]["arquivo"])
        gabarito = {str(year): expected_bronze_br.resumir(por_uf)}
        conferido(bronze.rodar_ano(year, manifesto[year], gabarito), f"bronze of {year}")

    def na_ouro(year: int) -> None:
        ouro.carregar_fato(year)
        conferido(ouro.conferir_ano(year), f"gold of {year}")

    problemas = []

    def na_entrada(year: int) -> None:
        dos_arquivos, estacoes = intake.inspect_delivery(intake.read_zip(Path(bronze.RAW) / manifesto[year]["arquivo"]))
        problemas.extend(f"{year}: {p}" for p in dos_arquivos)
        # A rejected file is left out of the stations read and would look like a vanished station.
        if year not in aceitar and not dos_arquivos:
            problemas.extend(f"{year}: {p}" for p in intake.republication_problems(estacoes, publicadas(prata, year)))

    for year in anos:
        cronometrar(year, lambda: na_entrada(year))
    recusar(problemas)

    bronze.criar_tabela()
    for year in anos:
        cronometrar(year, lambda: na_bronze(year))

    # The reference is read before silver rewrites any year.
    referencia = referencia_publicada(prata)
    for year in anos:
        if year not in aceitar and referencia:
            medias = medias_por_ano(prata.preparar(year))[0]
            problemas.extend(f"{year}: {p}" for p in intake.unit_problems(medias, referencia))
    recusar(problemas)

    prata.gravar_estacoes()
    conferido(prata.conferir_estacoes(), "silver stations")
    prata.criar_tabela_medicao()
    for year in anos:
        cronometrar(year, lambda: conferido(prata.conferir_ano(year, prata.load_year(year)), f"silver of {year}"))

    ouro.gravar_dimensoes()
    ouro.criar_tabela_fato()
    for year in anos:
        cronometrar(year, lambda: na_ouro(year))
    # A republished zip may change the versions of a station and orphan the fact of a year that did not change.
    for year in ouro.anos_orfaos():
        na_ouro(year)


def registrar(rodada: str, anos: list[int], manifesto: dict, duracao: dict[int, float], erro: str | None) -> None:
    fato = {} if erro else {
        r.year: r["count"] for r in
        spark.table("workspace.gold.fact_measurement_hourly").groupBy("year").count().collect()}
    agora = datetime.now(timezone.utc)
    linhas = [(rodada, year, manifesto[year]["sha256"], fato.get(year), "erro" if erro else "ok", erro,
               round(duracao[year], 1), agora) for year in anos]
    spark.createDataFrame(linhas, schema=ESQUEMA_LOG).write.mode("append").saveAsTable(LOG)


def main(forcar: tuple[int, ...] = ()) -> None:
    inicio = time.monotonic()
    manifesto = extract_zip.read_manifest(Path("/Volumes/workspace/inmet/raw"))
    anos = pending_years(manifesto, aprovados(), forcar)
    if not anos:
        print(f"no year changed: nothing to reprocess ({time.monotonic() - inicio:.1f} s)")
        return
    print(f"years to reprocess: {anos}")
    rodada = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    duracao = dict.fromkeys(anos, 0.0)
    try:
        carregar(anos, manifesto, duracao, etapas(), ACEITAR)
    except BaseException as e:
        registrar(rodada, anos, manifesto, duracao, f"{type(e).__name__}: {e}"[:500])
        raise
    registrar(rodada, anos, manifesto, duracao, None)
    print(f"run {rodada}: {len(anos)} year(s) in {time.monotonic() - inicio:.0f} s")


if __name__ == "__main__":
    main(FORCAR + tuple(int(a) for a in sys.argv[1:] if a.isdigit()))
