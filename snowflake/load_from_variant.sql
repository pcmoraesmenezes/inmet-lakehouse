-- Source: the four tables the web upload wizard created in FACT_MEASUREMENT_HOURLY.PUBLIC,
-- each with one VARIANT_COL column. Types come from contracts/gold.yaml.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE lakehouse_xs;

CREATE OR REPLACE TABLE lakehouse.gold.dim_station AS
SELECT
  VARIANT_COL:station_sk::BIGINT AS station_sk,
  VARIANT_COL:station_code::STRING AS station_code,
  VARIANT_COL:name::STRING AS name,
  VARIANT_COL:state::STRING AS state,
  VARIANT_COL:region::STRING AS region,
  VARIANT_COL:lat::DOUBLE AS lat,
  VARIANT_COL:lon::DOUBLE AS lon,
  VARIANT_COL:alt::DOUBLE AS alt,
  VARIANT_COL:founded_on::DATE AS founded_on,
  VARIANT_COL:first_year::INT AS first_year,
  VARIANT_COL:last_year::INT AS last_year,
  VARIANT_COL:is_current::BOOLEAN AS is_current
FROM FACT_MEASUREMENT_HOURLY.PUBLIC.dim_station;

CREATE OR REPLACE TABLE lakehouse.gold.dim_date AS
SELECT
  VARIANT_COL:date_sk::INT AS date_sk,
  VARIANT_COL:date::DATE AS date,
  VARIANT_COL:year::INT AS year,
  VARIANT_COL:quarter::INT AS quarter,
  VARIANT_COL:month::INT AS month,
  VARIANT_COL:day::INT AS day,
  VARIANT_COL:day_of_week::STRING AS day_of_week,
  VARIANT_COL:is_weekend::BOOLEAN AS is_weekend
FROM FACT_MEASUREMENT_HOURLY.PUBLIC.dim_date;

CREATE OR REPLACE TABLE lakehouse.gold.dim_hour AS
SELECT
  VARIANT_COL:hour_utc::INT AS hour_utc,
  VARIANT_COL:hour_local::INT AS hour_local,
  VARIANT_COL:period::STRING AS period
FROM FACT_MEASUREMENT_HOURLY.PUBLIC.dim_hour;

CREATE OR REPLACE TABLE lakehouse.gold.fact_measurement_hourly AS
SELECT
  VARIANT_COL:station_sk::BIGINT AS station_sk,
  VARIANT_COL:date_sk::INT AS date_sk,
  VARIANT_COL:hour_utc::INT AS hour_utc,
  VARIANT_COL:observed_at_utc::TIMESTAMP_NTZ AS observed_at_utc,
  VARIANT_COL:precip_mm::DOUBLE AS precip_mm,
  VARIANT_COL:pressure_mb::DOUBLE AS pressure_mb,
  VARIANT_COL:pressure_max_mb::DOUBLE AS pressure_max_mb,
  VARIANT_COL:pressure_min_mb::DOUBLE AS pressure_min_mb,
  VARIANT_COL:radiation_kj_m2::DOUBLE AS radiation_kj_m2,
  VARIANT_COL:air_temp_c::DOUBLE AS air_temp_c,
  VARIANT_COL:dew_point_c::DOUBLE AS dew_point_c,
  VARIANT_COL:temp_max_c::DOUBLE AS temp_max_c,
  VARIANT_COL:temp_min_c::DOUBLE AS temp_min_c,
  VARIANT_COL:dew_point_max_c::DOUBLE AS dew_point_max_c,
  VARIANT_COL:dew_point_min_c::DOUBLE AS dew_point_min_c,
  VARIANT_COL:humidity_max_pct::DOUBLE AS humidity_max_pct,
  VARIANT_COL:humidity_min_pct::DOUBLE AS humidity_min_pct,
  VARIANT_COL:humidity_pct::DOUBLE AS humidity_pct,
  VARIANT_COL:wind_direction_deg::DOUBLE AS wind_direction_deg,
  VARIANT_COL:wind_gust_ms::DOUBLE AS wind_gust_ms,
  VARIANT_COL:wind_speed_ms::DOUBLE AS wind_speed_ms,
  VARIANT_COL:year::INT AS year
FROM FACT_MEASUREMENT_HOURLY.PUBLIC.fact_measurement_hourly;
