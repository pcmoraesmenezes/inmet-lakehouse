-- Gerado por benchmarks/queries.py (lakehouse, MG, 2024). Não editar: a source_type é warehouse/sql/queries.sql.

SET TIME ZONE 'UTC';

 SELECT station_sk, station_code, first_year, last_year
  FROM workspace.gold.dim_station
  WHERE station_code = 'A502'
  ORDER BY first_year;

  SELECT
    (SELECT COUNT(*) FROM workspace.gold.dim_station WHERE state = 'MG') AS dim_mg,
    (SELECT COUNT(*) FROM workspace.gold.fact_measurement_hourly m
       JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
     WHERE e.state = 'MG') AS mg_fact;


-- Q1: As 20 estações com largest radiação média em um year | consumidor: analista de recurso
SELECT e.station_code, e.name, e.state,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.state = 'MG'
GROUP BY e.station_code, e.name, e.state
ORDER BY radiation_mean_kj_m2 DESC
LIMIT 20;

-- Q2: Vento médio por estação e mês, em um year | consumidor: analista de recurso
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month, AVG(m.wind_speed_ms) AS wind_mean_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.state = 'MG'
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q3: Radiação e vento médios por estação e day, em 30 days | consumidor: analista de recurso
SELECT e.station_code, CAST(m.observed_at_utc AS DATE) AS day,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01' AND e.state = 'MG'
GROUP BY e.station_code, CAST(m.observed_at_utc AS DATE)
ORDER BY e.station_code, day;

-- Q4: Série horária de uma estação em um mês | consumidor: analista de recurso
SELECT m.observed_at_utc,
       CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END AS radiation_kj_m2,
       m.wind_speed_ms, m.air_temp_c
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE e.station_code = 'A502' AND m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01'
ORDER BY m.observed_at_utc;

-- Q5: Relatório de um mês por UF, com estações, hours com vento, radiação e vento médios | consumidor: operações e finanças
SELECT e.state, COUNT(DISTINCT e.station_code) AS stations, COUNT(m.wind_speed_ms) AS hours_with_wind,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01' AND e.state = 'MG'
GROUP BY e.state
ORDER BY e.state;

-- Q6: Horas com measure de vento e de radiação por estação e mês, em um year | consumidor: operações e finanças
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month,
       COUNT(m.wind_speed_ms) AS hours_with_wind,
       COUNT(CASE WHEN m.radiation_kj_m2 <= 5000 THEN 1 END) AS hours_with_radiation
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.state = 'MG'
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q7: Tabela de features diária por estação, em um year | consumidor: ciência de data_rows
SELECT e.station_code, CAST(m.observed_at_utc AS DATE) AS day,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean,
       MAX(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_max,
       MIN(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_min,
       AVG(m.wind_speed_ms) AS wind_mean, MAX(m.wind_speed_ms) AS wind_max, MIN(m.wind_speed_ms) AS wind_min,
       AVG(m.air_temp_c) AS mean_temperature, MAX(m.air_temp_c) AS temp_max, MIN(m.air_temp_c) AS temp_min
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.state = 'MG'
GROUP BY e.station_code, CAST(m.observed_at_utc AS DATE)
ORDER BY e.station_code, day;

-- Q8: Anomalia da radiação média mensal de cada estação contra o mesmo mês nos outros years | consumidor: ciência de data_rows
WITH mensal AS (
    SELECT e.station_code, EXTRACT(YEAR FROM m.observed_at_utc) AS year, EXTRACT(MONTH FROM m.observed_at_utc) AS month,
           AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean
    FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
    WHERE 1 = 1 AND e.state = 'MG'
    GROUP BY e.station_code, EXTRACT(YEAR FROM m.observed_at_utc), EXTRACT(MONTH FROM m.observed_at_utc)
)
SELECT station_code, year, month, radiation_mean,
       radiation_mean - (SUM(radiation_mean) OVER (PARTITION BY station_code, month) - radiation_mean)
           / NULLIF(COUNT(radiation_mean) OVER (PARTITION BY station_code, month) - 1, 0) AS anomalia
FROM mensal
ORDER BY station_code, year, month;
