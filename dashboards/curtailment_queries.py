"""Prints and runs the four curtailment dashboard queries: how much, why, where and when."""
from pyspark.sql import SparkSession

OURO = "workspace.gold.plant_performance"
CORTE = "workspace.silver.ons_curtailment"

FONTE_DO_TIPO = "CASE tipo WHEN 'EOLIELÉTRICA' THEN 'Wind' ELSE 'Solar' END"
# Out of every 100 that could be generated, how many were not.
DE_CADA_100 = "round(100 * sum(frustrada_mwmed) / (sum(frustrada_mwmed) + sum(generation_mw_avg)), 1)"

CONSULTAS = {
    "quanto": """
SELECT concat({fonte}, ' ', year) AS period, {parte} AS per_100
FROM {ouro}
WHERE frustrada_mwmed IS NOT NULL AND (year = 2024 OR (tipo = 'EOLIELÉTRICA' AND year IN (2022, 2023)))
GROUP BY tipo, year
ORDER BY tipo, year""",
    "por_que": """
SELECT concat(CASE fonte WHEN 'eolica' THEN 'Wind' ELSE 'Solar' END, ': ',
              CASE razao WHEN 'CNF' THEN 'grid unstable if it generated' WHEN 'ENE' THEN 'surplus energy'
                         ELSE 'line or equipment out' END) AS reason,
       round(100 * sum(curtailed_mw_avg) / sum(sum(curtailed_mw_avg)) OVER (PARTITION BY fonte)) AS per_100
FROM {corte}
WHERE year = 2024 AND razao IS NOT NULL
GROUP BY fonte, razao
ORDER BY fonte, per_100 DESC""",
    "onde": """
SELECT concat({fonte}, ' ', state) AS state_label, {parte} AS per_100, count(DISTINCT unidade) AS plants_or_groups
FROM {ouro}
WHERE year = 2024 AND frustrada_mwmed IS NOT NULL
GROUP BY tipo, state
HAVING count(DISTINCT unidade) >= 5
ORDER BY tipo, per_100 DESC""",
    "quando": """
SELECT concat({fonte}, ': ', CASE WHEN hour(observed_at_local) < 6 THEN '00h to 06h'
                                  WHEN hour(observed_at_local) < 12 THEN '06h to 12h'
                                  WHEN hour(observed_at_local) < 18 THEN '12h to 18h'
                                  ELSE '18h to 24h' END) AS period,
       {parte} AS per_100
FROM {ouro}
WHERE year = 2024 AND frustrada_mwmed IS NOT NULL
GROUP BY 1, tipo, floor(hour(observed_at_local) / 6)
ORDER BY tipo, floor(hour(observed_at_local) / 6)""",
}

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")


def consulta(name: str) -> str:
    return CONSULTAS[name].format(ouro=OURO, corte=CORTE, fonte=FONTE_DO_TIPO, parte=DE_CADA_100).strip()


def main() -> None:
    for name in CONSULTAS:
        sql = consulta(name)
        print(f"-- {name}\n{sql}\n")
        spark.sql(sql).show(40, truncate=False)


if __name__ == "__main__":
    main()
