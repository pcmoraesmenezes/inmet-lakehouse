# inmet-lakehouse

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/header-dark.png">
  <img src="docs/images/header-light.png" alt="Heaviest of eight business queries over 39.7 million hourly readings: 60.6 s on the rigid PostgreSQL warehouse, 21.9 s on the tuned one, 1.8 s on the Delta lakehouse" width="846">
</picture>

Ten years of hourly weather data from every automatic station in Brazil (INMET, 2016 to 2025), plus the hourly generation of wind and solar plants (ONS) and their registry (ANEEL). The same data is loaded twice, into a deliberately rigid PostgreSQL warehouse and into a Delta lakehouse on Databricks, and every claim about what each design costs to operate and to change is measured.

## Three numbers

| | |
|---|---|
| **1.8 s** | The heaviest of eight business queries: the monthly radiation of every station against the same month in other years, over 39.7 million hourly readings. Rigid PostgreSQL takes 60.6 s, tuned PostgreSQL 21.9 s on the same rows. 95th percentile of ten runs. |
| **12 s** | To undo a test republication of a year with the wind in km/h, with Delta time travel. 40 s including a hash check of the 12 monthly reports. |
| **8 of 8** | Injected faults caught before they reach gold, in a test schema: a new column, duplicated rows, a changed altitude, a swapped unit, a new date format, a truncated file, a station copied under another code and an out-of-range value. |

One run each, on one machine and one free-tier workspace: read them as orders of magnitude, not as a hardware benchmark.

## How the data flows

```mermaid
flowchart LR
  A["INMET zips, ONS generation,<br/>ANEEL registry"] --> B["raw volume<br/>sha256 manifest"]
  B --> C["bronze<br/>text, unchanged"]
  C --> D["silver<br/>typed, UTC,<br/>quarantine"]
  D --> E["gold<br/>star schema"]
  E --> F["dashboards, monthly report,<br/>forecast features"]
  E --> G["Parquet export"]
  G --> H["Snowflake<br/>analyst role"]
```

The eight queries return identical results on Databricks, Snowflake and DuckDB (row counts and column sums compared, 39,698,570 fact rows). The Snowflake copy is a snapshot of the export, see `docs/adr/002-snowflake-reads-a-parquet-copy.md`.

## Quick start

The rigid warehouse, on your machine, with Docker and `uv`:

```
cp .env.example .env && docker compose up -d --wait postgres
uv run --env-file .env python -m ingest.download_inmet 2016
uv run --env-file .env python -m warehouse.run --year 2016 --zip --state MG
```

It downloads the 2016 file (102 MB), loads the 61 stations of Minas Gerais and prints `61 files, 504144 rows`, the starting point of the comparison below. If port 5440 is taken, set `PG_PORT` in `.env` before the first command. The lakehouse half needs a Databricks Free Edition workspace: see [docs/operations.md](docs/operations.md).

## Tests

```
uv run --group analysis --group dev pytest -q tests/
```

90 tests, with no database and no Databricks workspace. They cover the parsing rules, the quality gates, the injected faults and the parity between engines.

## Where things are

| Folder | Content |
|---|---|
| `ingest/` | Downloads from INMET, ONS and ANEEL, each with a manifest of checksums |
| `warehouse/` | The rigid PostgreSQL design: schema, ETL and the delivery simulation |
| `pipelines/` | The lakehouse: bronze, silver, gold, the incremental job and the forecast |
| `core/` | Rules used by both designs: parsing, quality and intake checks |
| `contracts/` | The data contracts of the published tables |
| `benchmarks/` | The measurements and the comparison between engines |
| `drills/` | Fault injection |
| `snowflake/` | Loading, access roles and parity queries on Snowflake |
| `analysis/` | Data exploration, maps and the monthly reports |

[docs/operations.md](docs/operations.md) explains how to run each part.

## The two architectures

**Rigid warehouse** (`warehouse/`, `core/`, `docker-compose.yml`): PostgreSQL 16, a fixed schema, and a batch ETL that deletes and reloads one station-year at a time. A cron job inside a container delivers one year every two minutes to simulate the yearly publication. Every run is recorded in `dw.load` and every delivery in `dw.delivery`.

**Lakehouse** (`pipelines/`): Delta tables on Databricks Free Edition, in medallion layers. The counts in this table are the first phase, Minas Gerais only. Nationwide, the bronze holds 49,669,731 lines, the gold fact 39,698,570 rows and the station dimension 906 versions.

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

<img src="dashboards/screenshots/01_solar.png" alt="Map of Brazil with 344 weather stations colored by the solar energy received per day in 2024" width="560">

Solar energy per day at 344 stations in 2024, darker is more sun (labels in Portuguese). The strongest readings are in the interior of the Northeast.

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

## Limitations

- Silver station metadata and the gold dimensions are rebuilt in full on every incremental run.
- The job is configured in the Databricks UI, not in the repository, and the catalog and schema names are fixed in the code.
- Only silver is gated before the write; gold is still checked after it.
- The Snowflake tables are a snapshot of one export, so a new year of data needs a new export and a new load.
- The Iceberg read, the Snowflake credit cost and the load by stage were not tested.

## Decisions

1. [Station coordinates are checked against the declared state, with a 10 km tolerance](docs/adr/001-border-tolerance.md)
2. [Snowflake reads a Parquet copy of gold, loaded as native tables](docs/adr/002-snowflake-reads-a-parquet-copy.md)
3. [The scheduled run is a Databricks Workflows job, not Airflow](docs/adr/003-databricks-workflows-instead-of-airflow.md)
4. [The analyst role reads gold only, proven with role switching on one account](docs/adr/004-analyst-access-by-role-on-one-account.md)
