"""Imprime e executa as quatro consultas do painel de corte: quanto, por quê, onde e quando."""
from pyspark.sql import SparkSession

OURO = "workspace.gold.plant_performance"
CORTE = "workspace.silver.ons_curtailment"

FONTE_DO_TIPO = "CASE tipo WHEN 'EOLIELÉTRICA' THEN 'Vento' ELSE 'Sol' END"
# De cada 100 que poderiam ser gerados, quantos não foram.
DE_CADA_100 = "round(100 * sum(frustrada_mwmed) / (sum(frustrada_mwmed) + sum(generation_mw_avg)), 1)"

CONSULTAS = {
    "quanto": """
SELECT concat({fonte}, ' ', ano) AS periodo, {parte} AS de_cada_100
FROM {ouro}
WHERE frustrada_mwmed IS NOT NULL AND (ano = 2024 OR (tipo = 'EOLIELÉTRICA' AND ano IN (2022, 2023)))
GROUP BY tipo, ano
ORDER BY tipo, ano""",
    "por_que": """
SELECT concat(CASE fonte WHEN 'eolica' THEN 'Vento' ELSE 'Sol' END, ': ',
              CASE razao WHEN 'CNF' THEN 'rede instável se gerasse' WHEN 'ENE' THEN 'sobrava energia'
                         ELSE 'linha ou equipamento fora' END) AS motivo,
       round(100 * sum(curtailed_mw_avg) / sum(sum(curtailed_mw_avg)) OVER (PARTITION BY fonte)) AS de_cada_100
FROM {corte}
WHERE ano = 2024 AND razao IS NOT NULL
GROUP BY fonte, razao
ORDER BY fonte, de_cada_100 DESC""",
    "onde": """
SELECT concat({fonte}, ' ', uf) AS estado, {parte} AS de_cada_100, count(DISTINCT unidade) AS usinas_ou_conjuntos
FROM {ouro}
WHERE ano = 2024 AND frustrada_mwmed IS NOT NULL
GROUP BY tipo, uf
HAVING count(DISTINCT unidade) >= 5
ORDER BY tipo, de_cada_100 DESC""",
    "quando": """
SELECT concat({fonte}, ': ', CASE WHEN hour(observed_at_local) < 6 THEN '0h às 6h'
                                  WHEN hour(observed_at_local) < 12 THEN '6h às 12h'
                                  WHEN hour(observed_at_local) < 18 THEN '12h às 18h'
                                  ELSE '18h às 24h' END) AS periodo,
       {parte} AS de_cada_100
FROM {ouro}
WHERE ano = 2024 AND frustrada_mwmed IS NOT NULL
GROUP BY 1, tipo, floor(hour(observed_at_local) / 6)
ORDER BY tipo, floor(hour(observed_at_local) / 6)""",
}

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def consulta(nome: str) -> str:
    return CONSULTAS[nome].format(ouro=OURO, corte=CORTE, fonte=FONTE_DO_TIPO, parte=DE_CADA_100).strip()


def main() -> None:
    for nome in CONSULTAS:
        sql = consulta(nome)
        print(f"-- {nome}\n{sql}\n")
        spark.sql(sql).show(40, truncate=False)


if __name__ == "__main__":
    main()
