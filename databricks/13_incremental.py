"""Roda bronze, prata e ouro só para os anos cujo zip mudou, e registra cada ano no log.

Anos em FORCAR ou passados como argumento são refeitos mesmo sem mudança.
"""
import importlib.util
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

PASTA = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(PASTA.parent))

from pyspark.sql import SparkSession

from analise import gabarito_bronze_br
from etl.incremental import anos_pendentes
from ingest import extrair_zip

# Anos a refazer mesmo sem mudança, além dos passados como argumento.
FORCAR: tuple[int, ...] = ()
LOG = "workspace.inmet.log_rodada"
ESQUEMA_LOG = ("rodada STRING, ano INT, sha256 STRING, linhas BIGINT, status STRING, erro STRING, "
               "duracao_s DOUBLE, registrado_em TIMESTAMP")

spark = SparkSession.builder.getOrCreate()


def etapa(arquivo: str):
    # Nome de arquivo que começa com número não se importa com import.
    spec = importlib.util.spec_from_file_location(f"etapa_{arquivo[:2]}", PASTA / arquivo)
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


def carregar(anos: list[int], manifesto: dict, duracao: dict[int, float]) -> None:
    bronze, prata, ouro = etapa("02_bronze.py"), etapa("04_prata.py"), etapa("05_ouro.py")

    def cronometrar(ano: int, trabalho) -> None:
        inicio = time.monotonic()
        try:
            trabalho()
        finally:
            duracao[ano] += time.monotonic() - inicio

    def na_bronze(ano: int) -> None:
        por_uf, _ = gabarito_bronze_br.contar_ano(Path(bronze.RAW) / manifesto[ano]["arquivo"])
        gabarito = {str(ano): gabarito_bronze_br.resumir(por_uf)}
        conferido(bronze.rodar_ano(ano, manifesto[ano], gabarito), f"bronze de {ano}")

    def na_ouro(ano: int) -> None:
        ouro.carregar_fato(ano)
        conferido(ouro.conferir_ano(ano), f"ouro de {ano}")

    bronze.criar_tabela()
    for ano in anos:
        cronometrar(ano, lambda: na_bronze(ano))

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
    manifesto = extrair_zip.ler_manifesto(Path("/Volumes/workspace/inmet/raw"))
    anos = anos_pendentes(manifesto, aprovados(), forcar)
    if not anos:
        print(f"nenhum ano mudou: nada a reprocessar ({time.monotonic() - inicio:.1f} s)")
        return
    print(f"anos a reprocessar: {anos}")
    rodada = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    duracao = dict.fromkeys(anos, 0.0)
    try:
        carregar(anos, manifesto, duracao)
    except BaseException as e:
        registrar(rodada, anos, manifesto, duracao, f"{type(e).__name__}: {e}"[:500])
        raise
    registrar(rodada, anos, manifesto, duracao, None)
    print(f"rodada {rodada}: {len(anos)} ano(s) em {time.monotonic() - inicio:.0f} s")


if __name__ == "__main__":
    main(FORCAR + tuple(int(a) for a in sys.argv[1:] if a.isdigit()))
