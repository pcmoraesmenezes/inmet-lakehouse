-- Same statements run on the lake (with the workspace. prefix); the numbers must match.
SELECT COUNT(*) AS fact_rows FROM gold.fact_measurement_hourly;
SELECT COUNT(*) AS station_versions FROM gold.dim_station;
SELECT d.year, COUNT(*) AS rows_in_year FROM gold.fact_measurement_hourly f
JOIN gold.dim_date d USING (date_sk) GROUP BY d.year ORDER BY d.year;
SELECT MIN(observed_at_utc) AS first_hour, MAX(observed_at_utc) AS last_hour FROM gold.fact_measurement_hourly;
