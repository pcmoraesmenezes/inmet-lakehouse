-- Gerado por benchmarks/queries.py (lakehouse, MG, 2024). Não editar: a fonte é warehouse/sql/queries.sql.

SET TIME ZONE 'UTC';

 SELECT station_sk, cod, first_year, last_year
  FROM workspace.gold.dim_station
  WHERE cod = 'A502'
  ORDER BY first_year;

  SELECT
    (SELECT COUNT(*) FROM workspace.gold.dim_station WHERE uf = 'MG') AS dim_mg,
    (SELECT COUNT(*) FROM workspace.gold.fact_measurement_hourly m
       JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
     WHERE e.uf = 'MG') AS fato_mg;


-- Q1: As 20 estações com maior radiação média em um ano | consumidor: analista de recurso
SELECT e.cod, e.nome, e.uf,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_media_kjm2
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.uf = 'MG'
GROUP BY e.cod, e.nome, e.uf
ORDER BY radiacao_media_kjm2 DESC
LIMIT 20;

-- Q2: Vento médio por estação e mês, em um ano | consumidor: analista de recurso
SELECT e.cod, EXTRACT(MONTH FROM m.observed_at_utc) AS mes, AVG(m.wind_speed_ms) AS vento_medio_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.uf = 'MG'
GROUP BY e.cod, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.cod, mes;

-- Q3: Radiação e vento médios por estação e dia, em 30 dias | consumidor: analista de recurso
SELECT e.cod, CAST(m.observed_at_utc AS DATE) AS dia,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_media_kjm2,
       AVG(m.wind_speed_ms) AS vento_medio_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01' AND e.uf = 'MG'
GROUP BY e.cod, CAST(m.observed_at_utc AS DATE)
ORDER BY e.cod, dia;

-- Q4: Série horária de uma estação em um mês | consumidor: analista de recurso
SELECT m.observed_at_utc,
       CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END AS radiation_kj_m2,
       m.wind_speed_ms, m.air_temp_c
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE e.cod = 'A502' AND m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01'
ORDER BY m.observed_at_utc;

-- Q5: Relatório de um mês por UF, com estações, horas com vento, radiação e vento médios | consumidor: operações e finanças
SELECT e.uf, COUNT(DISTINCT e.cod) AS estacoes, COUNT(m.wind_speed_ms) AS horas_com_vento,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_media_kjm2,
       AVG(m.wind_speed_ms) AS vento_medio_ms
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-06-01' AND m.observed_at_utc < '2024-07-01' AND e.uf = 'MG'
GROUP BY e.uf
ORDER BY e.uf;

-- Q6: Horas com medida de vento e de radiação por estação e mês, em um ano | consumidor: operações e finanças
SELECT e.cod, EXTRACT(MONTH FROM m.observed_at_utc) AS mes,
       COUNT(m.wind_speed_ms) AS horas_com_vento,
       COUNT(CASE WHEN m.radiation_kj_m2 <= 5000 THEN 1 END) AS horas_com_radiacao
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.uf = 'MG'
GROUP BY e.cod, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.cod, mes;

-- Q7: Tabela de atributos diária por estação, em um ano | consumidor: ciência de dados
SELECT e.cod, CAST(m.observed_at_utc AS DATE) AS dia,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_media,
       MAX(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_max,
       MIN(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_min,
       AVG(m.wind_speed_ms) AS vento_medio, MAX(m.wind_speed_ms) AS vento_max, MIN(m.wind_speed_ms) AS vento_min,
       AVG(m.air_temp_c) AS temp_media, MAX(m.air_temp_c) AS temp_max, MIN(m.air_temp_c) AS temp_min
FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
WHERE m.observed_at_utc >= '2024-01-01' AND m.observed_at_utc < '2025-01-01' AND e.uf = 'MG'
GROUP BY e.cod, CAST(m.observed_at_utc AS DATE)
ORDER BY e.cod, dia;

-- Q8: Anomalia da radiação média mensal de cada estação contra o mesmo mês nos outros anos | consumidor: ciência de dados
WITH mensal AS (
    SELECT e.cod, EXTRACT(YEAR FROM m.observed_at_utc) AS ano, EXTRACT(MONTH FROM m.observed_at_utc) AS mes,
           AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiacao_media
    FROM workspace.gold.fact_measurement_hourly m JOIN workspace.gold.dim_station e ON e.station_sk = m.station_sk
    WHERE 1 = 1 AND e.uf = 'MG'
    GROUP BY e.cod, EXTRACT(YEAR FROM m.observed_at_utc), EXTRACT(MONTH FROM m.observed_at_utc)
)
SELECT cod, ano, mes, radiacao_media,
       radiacao_media - (SUM(radiacao_media) OVER (PARTITION BY cod, mes) - radiacao_media)
           / NULLIF(COUNT(radiacao_media) OVER (PARTITION BY cod, mes) - 1, 0) AS anomalia
FROM mensal
ORDER BY cod, ano, mes;
