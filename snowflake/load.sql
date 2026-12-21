-- Files come from pipelines/jobs/export_gold.py, one folder per table, uploaded with
--   PUT file://<folder>/*.parquet @lakehouse.gold.export/<table>/ AUTO_COMPRESS = FALSE;
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE lakehouse_xs;
USE SCHEMA lakehouse.gold;

CREATE OR REPLACE TABLE dim_station USING TEMPLATE (
  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE(INFER_SCHEMA(
    LOCATION => '@export/dim_station/', FILE_FORMAT => 'parquet_format')));
CREATE OR REPLACE TABLE dim_date USING TEMPLATE (
  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE(INFER_SCHEMA(
    LOCATION => '@export/dim_date/', FILE_FORMAT => 'parquet_format')));
CREATE OR REPLACE TABLE dim_hour USING TEMPLATE (
  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE(INFER_SCHEMA(
    LOCATION => '@export/dim_hour/', FILE_FORMAT => 'parquet_format')));
CREATE OR REPLACE TABLE fact_measurement_hourly USING TEMPLATE (
  SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*)) FROM TABLE(INFER_SCHEMA(
    LOCATION => '@export/fact_measurement_hourly/', FILE_FORMAT => 'parquet_format')));

COPY INTO dim_station FROM @export/dim_station/ MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO dim_date FROM @export/dim_date/ MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO dim_hour FROM @export/dim_hour/ MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
COPY INTO fact_measurement_hourly FROM @export/fact_measurement_hourly/ MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
