"""Roda bronze, prata e ouro só para os anos cujo zip mudou, e registra cada ano no log.

Anos em FORCAR ou passados como argumento são refeitos mesmo sem mudança.
"""
import importlib.util
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from types import SimpleNamespace

PASTA = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(PASTA.parents[1]))

from pyspark.sql import SparkSession, functions as F

from analysis import expected_bronze_br
from core import intake
from core.incremental import anos_pendentes
from core.quality import REGRAS
from core.transform import COLUNAS_MEDIDA
from ingest import extract_zip

# Anos a refazer mesmo sem mudança, além dos passados como argumento.
FORCAR: tuple[int, ...] = ()
# Anos em que a diferença para o publicado foi conferida e vale. Não dispensa a conferência dos arquivos.
ACEITAR: tuple[int, ...] = ()
LOG = "workspace.inmet.log_rodada"
ESQUEMA_LOG = ("rodada STRING, ano INT, sha256 STRING, linhas BIGINT, status STRING, erro STRING, "
               "duracao_s DOUBLE, registrado_em TIMESTAMP")

spark = SparkSession.builder.getOrCreate()


def etapa(arquivo: str):
    # Um módulo novo a cada chamada: o teste de falhas troca as tabelas dele sem afetar o job.
    spec = importlib.util.spec_from_file_location(f"etapa_{Path(arquivo).parent.name}", PASTA.parent / arquivo)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def aprovados() -> dict[int, str]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {LOG} ({ESQUEMA_LOG}) USING DELTA")
    ultimos = spark.sql(f"SELECT ano, sha256, status FROM {LOG} "
                        f"QUALIFY row_number() OVER (PARTITION BY ano ORDER BY registrado_em DESC) = 1").collect()
    return {r.ano: r.sha256 for r in ultimos if r.status == "ok"}


def conferido(ok: bool, o_que: str) -> None:
    if not ok:
        raise RuntimeError(f"conferencia falhou: {o_que}")


def etapas() -> tuple:
    return etapa("bronze/inmet_lines.py"), etapa("silver/measurement.py"), etapa("gold/star_schema.py")


def publicadas(prata, ano: int) -> dict:
    if not spark.catalog.tableExists(prata.MEDICAO):
        return {}
    linhas = {r.cod: r["count"] for r in
              spark.table(prata.MEDICAO).filter(F.col("ano") == ano).groupBy("cod").count().collect()}
    nan = float("nan")
    return {r.cod: SimpleNamespace(lat=nan if r.lat is None else r.lat, lon=nan if r.lon is None else r.lon,
                                   alt=nan if r.alt is None else r.alt, linhas=linhas.get(r.cod, 0))
            for r in spark.table(prata.ESTACAO).filter(F.col("ano") == ano).collect()}


def medias_por_ano(df) -> list[dict]:
    # Valor fora de faixa vai para a quarentena e não pode deslocar a média.
    medias = [F.avg(F.when(F.expr(REGRAS[f"faixa_{c}"]), F.col(c))).alias(c) for c in COLUNAS_MEDIDA]
    return [r.asDict() for r in df.groupBy("ano").agg(*medias).collect()]


def referencia_publicada(prata) -> dict:
    if not spark.catalog.tableExists(prata.MEDICAO):
        return {}
    anos = medias_por_ano(spark.table(prata.MEDICAO))
    return {c: median(valores) for c in COLUNAS_MEDIDA if (valores := [a[c] for a in anos if a[c] is not None])}


def recusar(problemas: list[str]) -> None:
    if problemas:
        for problema in problemas:
            print(f"recusado: {problema}")
        raise intake.EntradaRecusada(f"{len(problemas)} problema(s) na entrega; primeiro: {problemas[0]}")


def carregar(anos: list[int], manifesto: dict, duracao: dict[int, float], modulos: tuple, aceitar: tuple = ()) -> None:
    bronze, prata, ouro = modulos

    def cronometrar(ano: int, trabalho) -> None:
        inicio = time.monotonic()
        try:
            trabalho()
        finally:
            duracao[ano] += time.monotonic() - inicio

    def na_bronze(ano: int) -> None:
        por_uf, _ = expected_bronze_br.contar_ano(Path(bronze.RAW) / manifesto[ano]["arquivo"])
        gabarito = {str(ano): expected_bronze_br.resumir(por_uf)}
        conferido(bronze.rodar_ano(ano, manifesto[ano], gabarito), f"bronze de {ano}")

    def na_ouro(ano: int) -> None:
        ouro.carregar_fato(ano)
        conferido(ouro.conferir_ano(ano), f"ouro de {ano}")

    problemas = []

    def na_entrada(ano: int) -> None:
        dos_arquivos, estacoes = intake.inspecionar(intake.ler_zip(Path(bronze.RAW) / manifesto[ano]["arquivo"]))
        problemas.extend(f"{ano}: {p}" for p in dos_arquivos)
        # Arquivo recusado fica de fora das estações lidas e pareceria estação sumida.
        if ano not in aceitar and not dos_arquivos:
            problemas.extend(f"{ano}: {p}" for p in intake.problemas_da_republicacao(estacoes, publicadas(prata, ano)))

    for ano in anos:
        cronometrar(ano, lambda: na_entrada(ano))
    recusar(problemas)

    bronze.criar_tabela()
    for ano in anos:
        cronometrar(ano, lambda: na_bronze(ano))

    # A referência é lida antes de a prata regravar qualquer ano.
    referencia = referencia_publicada(prata)
    for ano in anos:
        if ano not in aceitar and referencia:
            medias = medias_por_ano(prata.preparar(ano))[0]
            problemas.extend(f"{ano}: {p}" for p in intake.problemas_de_unidade(medias, referencia))
    recusar(problemas)

    prata.gravar_estacoes()
    conferido(prata.conferir_estacoes(), "estacoes da prata")
    prata.criar_tabela_medicao()
    for ano in anos:
        cronometrar(ano, lambda: conferido(prata.conferir_ano(ano, prata.carregar_ano(ano)), f"prata de {ano}"))

    ouro.gravar_dimensoes()
    ouro.criar_tabela_fato()
    for ano in anos:
        cronometrar(ano, lambda: na_ouro(ano))
    # Zip republicado pode mudar as versoes de uma estacao e soltar o fato de um ano que nao mudou.
    for ano in ouro.anos_orfaos():
        na_ouro(ano)


def registrar(rodada: str, anos: list[int], manifesto: dict, duracao: dict[int, float], erro: str | None) -> None:
    fato = {} if erro else {
        r.ano: r["count"] for r in
        spark.table("workspace.inmet.gold_fato_medicao_hora").groupBy("ano").count().collect()}
    agora = datetime.now(timezone.utc)
    linhas = [(rodada, ano, manifesto[ano]["sha256"], fato.get(ano), "erro" if erro else "ok", erro,
               round(duracao[ano], 1), agora) for ano in anos]
    spark.createDataFrame(linhas, schema=ESQUEMA_LOG).write.mode("append").saveAsTable(LOG)


def main(forcar: tuple[int, ...] = ()) -> None:
    inicio = time.monotonic()
    manifesto = extract_zip.ler_manifesto(Path("/Volumes/workspace/inmet/raw"))
    anos = anos_pendentes(manifesto, aprovados(), forcar)
    if not anos:
        print(f"nenhum ano mudou: nada a reprocessar ({time.monotonic() - inicio:.1f} s)")
        return
    print(f"anos a reprocessar: {anos}")
    rodada = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    duracao = dict.fromkeys(anos, 0.0)
    try:
        carregar(anos, manifesto, duracao, etapas(), ACEITAR)
    except BaseException as e:
        registrar(rodada, anos, manifesto, duracao, f"{type(e).__name__}: {e}"[:500])
        raise
    registrar(rodada, anos, manifesto, duracao, None)
    print(f"rodada {rodada}: {len(anos)} ano(s) em {time.monotonic() - inicio:.0f} s")


if __name__ == "__main__":
    main(FORCAR + tuple(int(a) for a in sys.argv[1:] if a.isdigit()))
