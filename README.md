# inmet-lakehouse

Ten years of hourly weather data from the automatic stations of Minas Gerais (INMET, 2016 to 2025), loaded twice: into a deliberately rigid data warehouse and into a Delta lakehouse. The goal is to measure, not to claim, what each design costs to operate and to change.

The source is public: INMET publishes one zip per year with one CSV per station. The format changed along the way, and the same station is republished with different metadata, which makes it a good test for both designs.

## The two architectures

**Rigid warehouse** (`warehouse/`, `core/`, `docker-compose.yml`): PostgreSQL 16, a fixed schema, and a batch ETL that deletes and reloads one station-year at a time. A cron job inside a container delivers one year every two minutes to simulate the yearly publication. Every run is recorded in `dw.load` and every delivery in `dw.delivery`.

**Lakehouse** (`pipelines/`): Delta tables on Databricks Free Edition, in medallion layers.

| Layer | Table | Content |
|---|---|---|
| Raw | volume `workspace.inmet.raw` | Original zips, with a manifest of sha256, size and `Last-Modified` per download |
| Bronze | `inmet_lines` | Every line of every MG CSV as text, plus file, year and ingestion time. 5,820,783 lines |
| Silver | `station_year`, `measurement` | Typed columns, one UTC timestamp for all three file layouts, rows with no measurement dropped and counted. 5,398,086 rows |
| Gold | `dim_station`, `dim_date`, `dim_hour`, `fact_measurement_hourly` | Star schema. The station dimension is versioned when position moves more than 100 m or altitude more than 50 m: 86 rows for 69 stations. The fact has 5,393,421 rows |

Each layer reconciles against the previous one by year (row counts, duplicates, per-column non-null counts) and stops with an error when the numbers disagree.

## What the data showed

- Three file layouts: 2016 to 2018 (`2016-01-01`, `00:00`, missing as `-9999`), 2019 (`2019/01/01`, `0000 UTC`, missing as an empty field), 2020 to 2025 (same as 2019, radiation unit spelled differently). The bronze layer absorbs all three unchanged. The rigid ETL failed on the first 2019 file.
- Station S122 is labelled MG but sits at latitude 3.4 and longitude -59.8. It stays in silver with `in_state = false` and is filtered out in gold.
- INMET revised the altitude of 56 of 67 stations between 2018 and 2019 (median 8 m, largest 381 m), and the position of 9 stations by more than 1 km. A station dimension without history silently rewrites the past.
- Solar radiation is missing in 94% of night hours by design. Apart from radiation, missing values range from 3.5% (2019) to 17.2% (2021).
- 286 radiation values exceed 5,000 kJ/m2 per hour, above the top-of-atmosphere limit, and are set to null.

## Measured comparison

Same operations on both sides, on a throwaway copy of the fact table. PostgreSQL ran in a local container. The lakehouse ran on Databricks Free Edition serverless compute. One run each, three for the queries, so read these as orders of magnitude, not as a hardware benchmark. Scripts: `benchmarks/measure_warehouse.py`, `benchmarks/measure_schema_change.py`, `benchmarks/measure_lakehouse.py`.

| Operation | PostgreSQL | Lakehouse |
|---|---|---|
| Fact table size | 845 MB (620 MB table, 225 MB index), 5.8M rows | 90 MB, 5.39M rows |
| Query, 1 day, all stations | 100 to 120 ms (full scan) | 0.84 to 0.92 s |
| Query, 1 day, 1 station | 0.1 ms | 0.78 s |
| Reprocess one station-year (A502, 2025) | 8,760 rows in 0.15 to 0.20 s | 8,710 rows in 5.06 s |
| Reprocess one whole year | not a unit of the ETL | 531,711 rows in 2.69 s |
| Delete one day of one station | 1.3 ms | 1.6 s |
| Add a nullable column | 0.00 s | 1.29 s |
| Add a `NOT NULL DEFAULT` column | 0.00 s | not supported by Delta |
| Change a column type, with a reader 1 s later | 6.6 s, reader waited 5.5 s | in-place change refused; rewrite 6.44 s, reader waited 1.18 s |
| Backfill the new column on every row | 23.6 s, table doubles until `VACUUM` | 4.70 s |
| `CHECK (precip_mm >= 0)` | 0.5 s, passes | fails: 217,258 rows violate it |

At this scale, 5 million rows and one user, PostgreSQL wins on point latency and the lakehouse wins on storage, bulk rewrites and non-blocking reads. The more important costs are structural: a format change, a partial load, and a dimension that forgets history. The size after the backfill is the current snapshot only; old Delta files stay in storage until a `VACUUM`, which was not measured. The row counts differ slightly because PostgreSQL also keeps rows with no measurement and station S122.

The failed `CHECK` is a semantic difference, not a data problem. There is no negative precipitation in the CSVs. The 217,258 rows are exactly the rows with a null `precip_mm`, so Delta counts a null as a violation where PostgreSQL does not. The portable form is `precip_mm IS NULL OR precip_mm >= 0`.

## Running it

Rigid warehouse (Docker and `uv`). The ETL reads `PG_USER`, `PG_PASSWORD` and optionally `PG_HOST`, `PG_PORT` (default 5440) and `PG_DB` (default `inmet_dw`) from the environment; `.env.example` has the two required ones.

```
cp .env.example .env
docker compose up -d postgres
docker exec -i inmet_pg sh -c 'psql -U "$POSTGRES_USER" -d inmet_dw' < warehouse/sql/schema.sql
uv run --env-file .env python -m warehouse.run --year 2016
```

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

## Limitations

- Silver station metadata and the gold dimensions are rebuilt in full on every incremental run.
- The job is configured in the Databricks UI, not in the repository, and the catalog and schema names are fixed in the code.
- Only silver is gated before the write; gold is still checked after it.
## Decisions

Decision records are in `docs/adr/`.
