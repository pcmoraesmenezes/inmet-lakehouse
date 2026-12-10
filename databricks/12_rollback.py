"""Ensaio de rollback: republica um ano do fato com o vento em km/h, volta pela versão do Delta e confere por hash.

Altera a ouro de verdade enquanto roda. Se for interrompido, o comando impresso no começo desfaz.
"""
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent if "__file__" in globals() else Path.cwd()
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession, functions as F

from analise.consultas import ORIGENS
from analise.impressao import SOMAS, resumo
from analise.relatorio_mensal import impressao, montar_csv, sql_do_mes

ANO = 2024
LIMITE_S = 300
FATO = "workspace.inmet.gold_fato_medicao_hora"
DIM_ESTACAO = "workspace.inmet.gold_dim_estacao"

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def tabela_inteira() -> dict[int, str]:
    registros = spark.sql(f"SELECT d.cod, f.ano, count(*), {SOMAS['lakehouse']} FROM {FATO} f "
                          f"JOIN {DIM_ESTACAO} d USING (estacao_sk) GROUP BY d.cod, f.ano").collect()
    return resumo([tuple(r) for r in registros])


def relatorio() -> list[str]:
    return [impressao(montar_csv([tuple(r) for r in spark.sql(
        sql_do_mes("lakehouse", ORIGENS["lakehouse"], ANO, mes)).collect()])) for mes in range(1, 13)]


def republicar_com_erro() -> None:
    errado = spark.table(FATO).filter(F.col("ano") == ANO).withColumn("vento_vel_ms", F.col("vento_vel_ms") * 3.6)
    errado.write.format("delta").mode("overwrite").option("replaceWhere", f"ano = {ANO}").saveAsTable(FATO)


def main() -> None:
    tabela_antes, relatorio_antes = tabela_inteira(), relatorio()
    versao = spark.sql(f"DESCRIBE HISTORY {FATO} LIMIT 1").first()["version"]
    voltar = f"RESTORE TABLE {FATO} TO VERSION AS OF {versao}"
    print(f"versao antes: {versao} | para desfazer na mao: {voltar}")
    try:
        republicar_com_erro()
        mudaram = sum(a != d for a, d in zip(relatorio_antes, relatorio()))
        print(f"republicado com erro: {mudaram} de 12 relatorios mudaram")
    finally:
        inicio = time.perf_counter()
        spark.sql(voltar)
        restaurar_s = time.perf_counter() - inicio
        print(f"restaurado para a versao {versao} em {restaurar_s:.1f} s")

    tabela_igual, relatorio_igual = tabela_inteira() == tabela_antes, relatorio() == relatorio_antes
    total_s = time.perf_counter() - inicio
    aprovado = mudaram == 12 and tabela_igual and relatorio_igual and total_s < LIMITE_S
    print(f"rollback restaurar {restaurar_s:.1f} s | restaurar e conferir {total_s:.1f} s")
    print(f"rollback tabela {'IGUAL' if tabela_igual else 'DIVERGE'} ({len(tabela_antes)} anos) | "
          f"relatorios {'IGUAIS' if relatorio_igual else 'DIVERGEM'} | {'APROVADO' if aprovado else 'REPROVADO'}")
    if not aprovado:
        raise SystemExit("o ensaio de rollback reprovou")


if __name__ == "__main__":
    main()
