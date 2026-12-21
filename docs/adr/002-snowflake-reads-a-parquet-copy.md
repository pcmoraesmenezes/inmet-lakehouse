# 2. Snowflake reads a Parquet copy of gold, loaded as native tables

Date: 2026-12-21. Status: accepted.

## Context

Gold lives in Delta tables on Databricks Free Edition. To check that it serves a second engine, the same eight queries (Q1 to Q8) have to run on Snowflake and return the same results. An Iceberg table in Snowflake needs an external volume in cloud storage, and this project has none. Reading the Delta tables through Iceberg metadata from outside Databricks was not attempted.

## Decision

Export the four gold tables the queries read (`dim_station`, `dim_date`, `dim_hour`, `fact_measurement_hourly`) as Parquet (`pipelines/jobs/export_gold.py`), upload the files and load them as native Snowflake tables with the types of `contracts/gold.yaml`. The upload used the web wizard, which lands each row in one `VARIANT` column; `snowflake/load_from_variant.sql` then builds the typed tables. The stage and `COPY INTO` route (`snowflake/load.sql`) was written and not run.

## Evidence

Row counts equal on both sides: 906, 3,653, 24 and 39,698,570. `benchmarks/parity.py` reduces each query to its row count and the sums and counts of its columns, and `benchmarks/compare_parity.py` compares them. The digests of Q1 to Q8 are equal on Snowflake, Databricks and DuckDB, which read the exported Parquet directly: 8 of 8 in the three pairs.

The first Snowflake run differed on Q1 only. The query did not say where missing values sort. Snowflake and PostgreSQL put them first on a descending order, Spark and DuckDB last, so six stations with no radiation in 2024 entered the top 20. The suite now orders `DESC NULLS LAST`.

## Consequences

The Snowflake copy is a snapshot. A new year of data needs a new export and a new load, and the storage is paid twice. The Iceberg read, the credit cost per query and the load by stage were not tested. The Q1 timings measured earlier on PostgreSQL used the old ordering and may have returned those six stations.
