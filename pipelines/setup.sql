CREATE SCHEMA IF NOT EXISTS workspace.inmet;
CREATE VOLUME IF NOT EXISTS workspace.inmet.raw;
CREATE SCHEMA IF NOT EXISTS workspace.bronze;
CREATE SCHEMA IF NOT EXISTS workspace.silver;
CREATE SCHEMA IF NOT EXISTS workspace.gold;
CREATE SCHEMA IF NOT EXISTS workspace.ops;

SELECT COUNT(*) FROM workspace.gold.fact_measurement_hourly;
SELECT count(*) FROM workspace.gold.dim_station;

SELECT d.year, COUNT(*) FROM workspace.gold.fact_measurement_hourly f
JOIN workspace.gold.dim_date d USING (date_sk) 
group by d.year 
ORDER BY d.year;
