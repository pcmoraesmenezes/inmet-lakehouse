# 4. The analyst role reads gold only, proven with role switching on one account

Date: 2026-12-21. Status: accepted.

## Context

An analyst should read the gold tables and nothing from the layers below. Proving a refusal normally takes a second user. This project runs on a single account and a single e-mail, on trial and free plans.

## Decision

In Snowflake, the role `analyst` has `SELECT` on the gold schema and `USAGE` on the database, schema and warehouse (`snowflake/setup.sql`). The raw copy of the fact table sits in a `landing` schema with no grant to the role (`snowflake/landing.sql`, a zero-copy clone). The proof switches to the role in the same session with `USE ROLE analyst` and runs `snowflake/access_check.sql`.

## Evidence

As `analyst`, a count on `gold.fact_measurement_hourly` returns 39,698,570 rows, and a count on `landing.fact_measurement_hourly` is refused. The refusal was reported by the author; the error text was not captured. In Databricks, the Lineage tab of `workspace.gold.fact_measurement_hourly` shows the silver tables and the incremental notebook as sources, and the export, the parity script and the incremental notebook as consumers.

## Consequences

A role switch inside one account shows which grants exist and what they refuse. It does not show how a second person signs in or how the platform handles a user without the role. Unity Catalog grants and groups were not exercised, because that needs a second identity.
