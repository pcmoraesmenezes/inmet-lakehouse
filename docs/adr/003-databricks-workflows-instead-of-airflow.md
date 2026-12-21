# 3. The scheduled run is a Databricks Workflows job, not Airflow

Date: 2026-12-21. Status: accepted.

## Context

The pipeline is one chain: download what changed at the sources (`pipelines/jobs/download.py`), then bronze, silver and gold for the years whose file changed (`pipelines/jobs/incremental.py`). It needs one schedule, a retry and an alert when a run fails. The compute is Databricks Free Edition serverless, which limits concurrent job tasks and runs one workspace.

## Decision

Run the chain as a Databricks Workflows job with a retry and an e-mail alert on failure. Do not add Airflow.

## Evidence

A job whose first task failed on purpose before the incremental run: the first execution failed and the second recovered on its own. The failure e-mail is configured; its delivery was not checked. The incremental run is idempotent by design: a year whose source file has the same sha256 as the last successful run in `workspace.ops.run_log` is skipped, and a retry reloads only what failed. This evidence comes from runs reported by the author; the run list was not exported to the repository.

## Consequences

Airflow would add a server to keep alive for a two-step chain that Workflows already schedules, retries and alerts. The cost is that the job definition lives in the Databricks interface and not in the repository, so it is not reviewable or reproducible from the code. Revisit this if the pipeline needs dependencies between several jobs, backfills across many dates or tasks outside Databricks.
