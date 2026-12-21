-- Business query suite: each one is the question of a consumer of the platform.
-- {origin} brings the tables of each engine (alias m for the measurements, e for the station) and
-- {scope} limits to MG or keeps Brazil. Radiation above 5000 kJ/m2 per hour does not count,
-- because it exceeds the limit at the top of the atmosphere.

-- Q1: The 20 stations with the highest mean radiation in a year | consumer: resource analyst
SELECT e.station_code, e.name, e.state,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, e.name, e.state
ORDER BY radiation_mean_kj_m2 DESC NULLS LAST
LIMIT 20;

-- Q2: Mean wind per station and month, in a year | consumer: resource analyst
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month, AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q3: Mean radiation and wind per station and day, over 30 days | consumer: resource analyst
SELECT e.station_code, CAST(m.observed_at_utc AS DATE) AS day,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01' {scope}
GROUP BY e.station_code, CAST(m.observed_at_utc AS DATE)
ORDER BY e.station_code, day;

-- Q4: Hourly series of one station in one month | consumer: resource analyst
SELECT m.observed_at_utc,
       CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END AS radiation_kj_m2,
       m.wind_speed_ms, m.air_temp_c
FROM {origin}
WHERE e.station_code = '{station}' AND m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01'
ORDER BY m.observed_at_utc;

-- Q5: Report of one month per state, with stations, hours with wind, mean radiation and wind | consumer: operations and finance
SELECT e.state, COUNT(DISTINCT e.station_code) AS stations, COUNT(m.wind_speed_ms) AS hours_with_wind,
       AVG(CASE WHEN m.radiation_kj_m2 <= 5000 THEN m.radiation_kj_m2 END) AS radiation_mean_kj_m2,
       AVG(m.wind_speed_ms) AS wind_mean_ms
FROM {origin}
WHERE m.observed_at_utc >= '{year}-06-01' AND m.observed_at_utc < '{year}-07-01' {scope}
GROUP BY e.state
ORDER BY e.state;

-- Q6: Hours with wind and radiation measures per station and month, in a year | consumer: operations and finance
SELECT e.station_code, EXTRACT(MONTH FROM m.observed_at_utc) AS month,
       COUNT(m.wind_speed_ms) AS hours_with_wind,
       COUNT(CASE WHEN m.radiation_kj_m2 <= 5000 THEN 1 END) AS hours_with_radiation
FROM {origin}
WHERE m.observed_at_utc >= '{year}-01-01' AND m.observed_at_utc < '{next_year_value}-01-01' {scope}
GROUP BY e.station_code, EXTRACT(MONTH FROM m.observed_at_utc)
ORDER BY e.station_code, month;

-- Q7: Daily feature table per station, in a year | consumer: data science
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

-- Q8: Anomaly of the monthly mean radiation of each station against the same month in other years | consumer: data science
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
