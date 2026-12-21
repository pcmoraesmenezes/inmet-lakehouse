-- Raw copy of the fact table as the upload wizard landed it (one VARIANT column), kept in a layer
-- the analyst role has no grant on. CLONE shares the storage, nothing is copied.
USE ROLE ACCOUNTADMIN;
CREATE SCHEMA IF NOT EXISTS lakehouse.landing;
CREATE OR REPLACE TABLE lakehouse.landing.fact_measurement_hourly
  CLONE FACT_MEASUREMENT_HOURLY.PUBLIC.FACT_MEASUREMENT_HOURLY;
