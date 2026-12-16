-- Suíte de consultas de negócio: cada uma é a question de um consumidor da plataforma.
-- {origin} traz as tabelas de cada engine (alias m para as medições, e para a estação) e
-- {scope} limita a MG ou deixa o Brasil. Radiação above de 5000 kJ/m2 por hour não conta,
-- porque passes do limit no topo da atmosfera.

-- Q1: As 20 estações com largest radiação média em um year | consumidor: analista de recurso
SELECT e.station_code, e.name, e.state,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, e.name, e.state
ORDER BY radiation_mean_kj_m2 DESC
LIMIT 20;

-- Q2: Vento médio por estação e mês, em um year | consumidor: analista de recurso
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month, AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q3: Radiação e vento médios por estação e day, em 30 days | consumidor: analista de recurso
SELECT e.station_code, CAST(m.observed_at_utc AS DATE) AS day,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01' {scope}
GROUP BY e.station_code, CAST(m.observed_at_utc AS DATE)
ORDER BY e.station_code, day;

-- Q4: Série horária de uma estação em um mês | consumidor: analista de recurso
SELECT m.observed_at_utc,
       CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END AS radiation_kj_m2,
       m.wind_speed_ms, m.air_temp_c
FROM {origin}
WHERE e.station_code = '{station}' AND m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01'
ORDER BY m.observed_at_utc;

-- Q5: Relatório de um mês por UF, com estações, hours com vento, radiação e vento médios | consumidor: operações e finanças
SELECT e.state, COUNT(DISTINCT e.station_code) AS stations, COUNT(m.wind_speed_ms) AS hours_with_wind,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01' {scope}
GROUP BY e.state
ORDER BY e.state;

-- Q6: Horas com measure de vento e de radiação por estação e mês, em um year | consumidor: operações e finanças
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month,
       COUNT(m.wind_speed_ms) AS hours_with_wind,
       COUNT(CASE WHEN m.radiation_kj_m2 <= 5000 THEN 1 END) AS hours_with_radiation
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q7: Tabela de features diária por estação, em um year | consumidor: ciência de data_rows
SELECT e.station_code, CAST(m.observed_at_utc AS DATE) AS day,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean,
       MAX(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_max,
       MIN(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_min,
       AVG(m.wind_speed_ms) AS wind_mean, MAX(m.wind_speed_ms) AS wind_max, MIN(m.wind_speed_ms) AS wind_min,
       AVG(m.air_temp_c) AS mean_temperature, MAX(m.air_temp_c) AS temp_max, MIN(m.air_temp_c) AS temp_min
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, CAST(m.observed_at_utc AS DATE)
ORDER BY e.station_code, day;

-- Q8: Anomalia da radiação média mensal de cada estação contra o mesmo mês nos outros years | consumidor: ciência de data_rows
WITH mensal AS (
    SELECT e.station_code, EXTRACT(YEAR FROM m.observed_at_utc) AS year, EXTRACT(MONTH FROM m.observed_at_utc) AS month,
           AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean
    FROM {origin}
    WHERE 1 = 1 {scope}
    GROUP BY e.station_code, EXTRACT(YEAR FROM m.observed_at_utc), EXTRACT(MONTH FROM m.observed_at_utc)
)
SELECT station_code, year, month, radiation_mean,
       radiation_mean - (SUM(radiation_mean) OVER (PARTITION BY station_code, month) - radiation_mean)
           / NULLIF(COUNT(radiation_mean) OVER (PARTITION BY station_code, month) - 1, 0) AS anomalia
FROM mensal
ORDER BY station_code, year, month;
