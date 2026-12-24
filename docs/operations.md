# Operations

How to run each part of the project. The [README](../README.md) has the short version.

## Loading the data

Rigid warehouse (Docker and `uv`): the three commands of the [quick start](../README.md#quick-start). The ETL reads `PG_USER` and `PG_PASSWORD` (both in `.env.example`) and optionally `PG_HOST`, `PG_PORT` (default 5440) and `PG_DB` (default `inmet_dw`) from the environment. `INMET_RAW` is the folder that holds the downloaded zips and their manifest (`data/raw` in `.env.example`). `warehouse/sql/schema.sql` is applied by the database container on its first start. More years: `--year 2016 2017 2018`.

`docker compose up -d etl` starts the simulation: a container that delivers one year every two minutes into a second database, `inmet_sim`, created with `warehouse/sql/schema.sql` plus the delivery ledger in `warehouse/sql/simulation.sql`. Raw CSVs go in `work/csv_mg/<year>/` and are not versioned.

Lakehouse: add the repository as a Git folder in Databricks, download the zips into the volume with `ingest/download_inmet.py`, then run `pipelines/bronze/inmet_lines.py`, which extracts one year at a time, loads the whole country into `inmet_lines` and checks it against `analysis/expected_bronze_br.py`, a count taken straight from the zips. `pipelines/silver/measurement.py` and `pipelines/gold/star_schema.py` build the next layers. Run `pipelines/setup.sql` once to create the schemas. Every layer is safe to rerun: loads replace one year at a time.

Silver publishes only rows that pass the rules in `core/quality.py`, which are also Delta `CHECK` constraints on `measurement`. Rejected rows go to `quarantine` with the names of the broken rules, and a year with more than 1% rejected is not published.

Before loading, `core/intake.py` refuses a delivery with unexpected columns, unreadable dates, a cut file or a station copied under another code, and compares it with what is published (moved station, missing rows, yearly means outside 0.8 to 1.25 times the median, which is how a silent unit swap shows). `drills/inject_faults.py` injects eight faults into a test schema.

`ingest/download_ons.py` downloads the hourly generation per plant published by ONS (2016 to 2024, Parquet) into the same volume, with its own manifest.

`ingest/download_curtailment.py` downloads the ONS curtailment data (wind from October 2021, solar from April 2024, both to December 2024), and `pipelines/bronze/ons_curtailment.py` and `pipelines/silver/ons_curtailment.py` load it at its half-hour grain, with the limit, the reference generation, the energy not generated and the reason. `pipelines/gold/plant_performance.py` joins generation, the matched station and curtailment into one row per plant or plant group and hour. Curtailment is null where ONS publishes none, which means unknown rather than zero. INMET stamps the end of the measured hour and ONS the start, so weather is shifted by one hour. `dashboards/curtailment_review.py` prints the curtailed share by state and by hour of day. `dashboards/curtailment_queries.py` prints and runs the four queries behind the curtailment dashboard.

`pipelines/gold/forecast_features.py` builds the day-ahead features per plant or plant group and hour, using nothing newer than 24 hours before the target, and `pipelines/ml/forecast.py` trains gradient boosted trees on 2022 and 2023 and scores 2024 against persistence (same hour yesterday), on hours known not to be curtailed. Curtailment is unknown for solar before April 2024, so some curtailed solar hours remain in training.

`ingest/download_siga.py` downloads the ANEEL registry of generation plants (SIGA, ODbL licence), used to locate the plants behind the ONS generation. `pipelines/silver/ons_plant_location.py` links them: a location is known for 95% of the wind energy and 52% of the solar energy from 2016 to 2024, and the rest of the solar is state-level aggregates of small and rooftop plants, which have no location.

Each plant or plant group is matched, year by year, to the nearest INMET station with data within 100 km. How well a station stands for another point was measured between pairs of stations in 2024, with the daily and seasonal cycle removed (`analysis/similarity.py`): daily radiation correlates 0.90 under 25 km and 0.78 at 75 to 100 km, while hourly wind correlates only 0.39 even under 25 km, so station wind is a weak stand-in for the wind at a wind farm at any distance.

`pipelines/jobs/incremental.py` runs bronze, silver and gold only for the years whose zip differs from the last successful run in `workspace.ops.run_log`. Years passed as arguments are reloaded anyway. On Free Edition the full load of the ten years took 1,661 s and reloading one year took 246 s (one run each).

Data and databases created before the English names: run `pipelines/jobs/rename_manifest_keys.py` once on Databricks, and `warehouse/sql/rename_to_english.sql` once per Postgres database.

## Snowflake

`pipelines/jobs/export_gold.py` writes the four gold tables the queries read as Parquet in the volume. `snowflake/setup.sql` creates the warehouse (with a credit cap), the schemas, the stage and the `analyst` role, which can read gold and nothing else. Upload the Parquet, then `snowflake/load_from_variant.sql` (after a wizard upload) or `snowflake/load.sql` (stage and `COPY INTO`, written and not run) creates the typed tables. `snowflake/landing.sql` and `snowflake/access_check.sql` show the role being refused on the raw layer.

To compare engines, run `warehouse/sql/parity_lakehouse_br.sql` on Databricks and `snowflake/parity_snowflake_br.sql` on Snowflake, download each result as CSV and run `python -m benchmarks.compare_parity <csv> <csv>`. `python -m benchmarks.parity <engine> BR 2024` regenerates the statements.
