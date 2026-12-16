"""Prints and runs the four curtailment dashboard queries: how much, why, where and when."""
from pyspark.sql import SparkSession

GOLD = "workspace.gold.plant_performance"
CURTAILMENT = "workspace.silver.ons_curtailment"

SOURCE_OF_TYPE = "CASE plant_type WHEN 'EOLIELÉTRICA' THEN 'Wind' ELSE 'Solar' END"
# Out of every 100 that could be generated, how many were not.
PER_100 = "round(100 * sum(curtailed_mw_avg_value) / (sum(curtailed_mw_avg_value) + sum(generation_mw_avg)), 1)"

QUERIES = {
    "quanto": """
SELECT concat({source_type}, ' ', year) AS period, {parte} AS per_100
FROM {gold}
WHERE curtailed_mw_avg_value IS NOT NULL AND (year = 2024 OR (plant_type = 'EOLIELÉTRICA' AND year IN (2022, 2023)))
GROUP BY plant_type, year
ORDER BY plant_type, year""",
    "why": """
SELECT concat(CASE source_type WHEN 'wind' THEN 'Wind' ELSE 'Solar' END, ': ',
              CASE razao WHEN 'CNF' THEN 'grid unstable if it generated' WHEN 'ENE' THEN 'surplus energy'
                         ELSE 'line or equipment out' END) AS reason,
       round(100 * sum(curtailed_mw_avg) / sum(sum(curtailed_mw_avg)) OVER (PARTITION BY source_type)) AS per_100
FROM {curtailment}
WHERE year = 2024 AND razao IS NOT NULL
GROUP BY source_type, razao
ORDER BY source_type, per_100 DESC""",
    "onde": """
SELECT concat({source_type}, ' ', state) AS state_label, {parte} AS per_100, count(DISTINCT unit) AS plants_or_groups
FROM {gold}
WHERE year = 2024 AND curtailed_mw_avg_value IS NOT NULL
GROUP BY plant_type, state
HAVING count(DISTINCT unit) >= 5
ORDER BY plant_type, per_100 DESC""",
    "moment": """
SELECT concat({source_type}, ': ', CASE WHEN hour(observed_at_local) < 6 THEN '00h to 06h'
                                  WHEN hour(observed_at_local) < 12 THEN '06h to 12h'
                                  WHEN hour(observed_at_local) < 18 THEN '12h to 18h'
                                  ELSE '18h to 24h' END) AS period,
       {parte} AS per_100
FROM {gold}
WHERE year = 2024 AND curtailed_mw_avg_value IS NOT NULL
GROUP BY 1, plant_type, floor(hour(observed_at_local) / 6)
ORDER BY plant_type, floor(hour(observed_at_local) / 6)""",
}

spark = SparkSession.builder.getOrCreate()
spark.check_result.set("spark.sql.session.timeZone", "UTC")


def query(name: str) -> str:
    return QUERIES[name].format(gold=GOLD, curtailment=CURTAILMENT, source_type=SOURCE_OF_TYPE, part=PER_100).strip()


def main() -> None:
    for name in QUERIES:
        sql = query(name)
        print(f"-- {name}\n{sql}\n")
        spark.sql(sql).show(40, truncate=False)


if __name__ == "__main__":
    main()
