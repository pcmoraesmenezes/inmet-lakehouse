-- Run with "Run all". The first query must return rows; the second must fail with
-- "does not exist or not authorized", because the analyst role has no grant on landing.
USE ROLE analyst;
USE WAREHOUSE lakehouse_xs;
SELECT COUNT(*) AS gold_rows FROM lakehouse.gold.fact_measurement_hourly;
SELECT COUNT(*) AS landing_rows FROM lakehouse.landing.fact_measurement_hourly;
