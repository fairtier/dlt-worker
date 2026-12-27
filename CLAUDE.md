# dlt-worker

Worker that runs declarative dlt pipelines from a git-synced definition checkout, polling the FairTier API only for triggers and credentials.

Published as `github.com/fairtier/dlt-worker`. Docker images at `ghcr.io/fairtier/dlt-worker`.

## Commands

```bash
# Run tests
uv run pytest -v

# Run tests with coverage
uv run pytest -v --cov=dlt_worker --cov-report=term-missing

# Lint & format
uv run ruff check .
uv run ruff format --check .

# Type check
uv run ty check

# Run locally (requires env vars — see README.md for configuration)
uv run python -m dlt_worker
```

## Linting & Type Checking

We use [ruff](https://github.com/astral-sh/ruff) for linting/formatting and [ty](https://github.com/astral-sh/ty) for type checking (both from Astral). Config is in [`pyproject.toml`](./pyproject.toml).

All code must pass `uv run ruff check .`, `uv run ruff format --check .`, and `uv run ty check` with zero errors before committing.

## Package Management

We use [uv](https://github.com/astral-sh/uv) for dependency management. The lockfile (`uv.lock`) is committed.

## Project Structure

```
src/dlt_worker/       # Application source
  __main__.py         # Entry point (python -m dlt_worker)
  config.py           # Environment variable configuration
  health.py           # Kubernetes health check server
  telemetry.py        # OpenTelemetry traces + metrics (no-op unless an OTLP endpoint is set)
  main.py             # Main poll loop with graceful shutdown; a tick runs pipelines → workflows → transformations (README "Workflows" for the dedupe rules, step retries and on_failure). A workflow run's reports go through _WorkflowReporter, whose answers carry a cancel; while a step runs a background thread re-sends the last report to ask (README "Cancelling a run"). Runs stamp their own start via the _utcnow() seam; the schedule baseline is _Tick.now (README "Run start vs. schedule baseline")
  pipeline_files.py   # Files mode: load pipeline definitions from a git checkout; the file stem is the pipeline name (README "Pipeline names"), id: optional; a file without id: joins the poll by name, checked against the poll's dlt_name (main._joins_poll); a file with id: runs only at the name the poll serves for it (main._moved_files: a move workspace-api has not taken does not run)
  cron_schedule.py    # A schedule is held to workspace-api's cron rule (the vendored schema's schedule pattern + the backwards-range check), never croniter's looser one; a file the workspace refuses for its schedule never runs (README "A schedule is held to workspace-api's cron rule")
  scheduler_state.py  # Files mode: worker-owned last_run_at (scheduler.json), keyed by dlt_name (main._state_key: never by name, which passes to a re-created pipeline) and, while files carry id:, by id too; adopt_names()/sync_ids() move older workers' name and id entries
  pipeline_runner.py  # dlt pipeline execution (child process only); dlt_pipeline_name: dlt gets the file's dlt_name, never just the display name (README "Pipeline names"); pins dlt's load.workers to 1 (README "One table at a time")
  iceberg_stream.py   # Streamed Iceberg append/replace in place of dlt's materializing load; evolves tables with the columns they lack made nullable (README "Schema changes between runs"); hands a merge to iceberg_merge
  iceberg_merge.py    # The worker's own merge (README "Merge"): one job per table chain, key ranges under the cgroup-anon budget, sorted probe, one streamed rewrite per file with existing position deletes applied, one overwrite commit per table with a replay marker, nested tables, insert-only, hard_delete. Built on PyIceberg private helpers, so pyiceberg is pinned exactly
  iceberg_merge_guard.py  # Refuses a merge when PyIceberg would miss some of the table's deletes and bring the rows back (one of iceberg_merge's gates)
  nested_merge_guard.py   # Refuses a merge into nested tables that append or replace filled, before dlt reads the source; checks only the resources that merge
  rest_api_schema.py  # Generates the rest_api source_config JSON Schema from dlt's RESTAPIConfig + FairTier overlay; `uv run python -m dlt_worker.rest_api_schema` rewrites schemas/ (README "The rest_api format")
  schemas/            # rest_api_source_config.schema.json — generated, committed, vendored by workspace-api; a test fails when it drifts from the installed dlt. workspace_pipeline.schema.json — vendored from workspace-api (scripts/vendor-workspace-api.sh), never edited here
  rest_api_config.py  # rest_api: old-format refusal, schema + rule checks, $secret resolution, origin binding, pipeline disposition injected as resource_defaults
  credential_binding.py   # filesystem/duckdb/sql_database (connection in source_config): refuses a run whose definition sends the credentials elsewhere than the `destination` workspace-api bound them to (README "Where a credential may go")
  paginator_fallback.py   # Notices per resource when dlt fell back to reading a single page (no paginator set); the run report carries it as a `paginator_fallback` warning
  source_config_check.py  # Every non-rest_api source_config: refuses a key workspace-api's vendored pipeline schema does not name (README "Supported source types"); keys only, values stay the builders'
  source_test.py      # "Test connection" probes (duckdb, sql_database, rest_api): read at most a row/page per table or resource, land nothing, scrubbed messages (README "Source tests")
  run_isolation.py    # Subprocess-per-run for pipelines AND dbt: releases post-run memory, contains OOM kills, keeps dlt out of the poll loop, and kills a run's whole process group at its deadline or when a cancel event (its workflow run's) is set — the run then ends `cancelled`
  memory.py           # release_memory(): gc + Arrow pool + glibc malloc_trim. Three holders, three separate asks — freeing one does not free the others. Also the cgroup's limit and anon, which the merge and the extract budget from
  sql_chunks.py       # sql_database chunks sized by bytes from the cgroup's free memory, not dlt's fixed 50,000 rows; source_config.chunk_size is the cap (README "Supported source types")
  transformation_runner.py  # dbt transformation execution: clone, profile, allowlisted env, the dbt-oss binary as a subprocess (child process only)
  dbt_runner.py       # Runs dbt in a container of its own: the server and one-run process there, and the worker's side that sends the checkout. Server half stays import-light: it never exits
  catalog_token.py    # dbt's own short-lived catalog token: reads it, checks access before a run, explains a run that outlived it. Never falls back to the OAuth client
  dbt_runner.py       # The dbt container's runner, and with --once the runner of a run pod (nonce + network check)
  dbt_job.py          # DBT_RUN_MODE=pod: one Kubernetes Job per dbt run, over plain REST (no kubernetes package)
  probes.py           # Operator checks run with kubectl exec: `dbt-isolation` (README "Checking that dbt can't read the worker's secrets") and `metadata-address --pods N` (README "Checking that new pods can't reach the metadata address"); statuses and exit codes only, never content
  dbt_project.py      # Makes the run's clone v2-ready: lake catalog merge, v2 flags when missing, on-run-start SET GLOBAL + setting guards, the create_table_as macro
  dbt_macros/         # dbt-oss's duckdb__create_table_as + Iceberg write.parquet.row-group-size, written into the clone (DuckDB 2.0 buffers 128 MB row groups otherwise). Follows DBT_VERSION in the Dockerfile
  dbt_results.py      # Reads target/run_results.json into the per-node report
  snapshot.py         # State-snapshot webhook — parent-side, so it can't drag dlt in
  report_outbox.py    # Final run reports not delivered yet, on the worker's volume ($DLT_STATE_DIR/..run-reports), sent again at startup and every tick (README "Undelivered final reports"); plus ..run-reports-ran/ markers that outlive them, the record that a served id ran here (main._finished_here)
  workspace_db.py     # Local-first run recording into the workspace Postgres database; reads a finished pipeline, transformation or workflow run back as its report (main._redeliver: a run id executes at most once, a served id's wait is bounded by main._SERVED_RUN_MAX_ATTEMPTS, README local-first section); a column a newer migration adds (pipeline_runs.warnings) is written when present, left out when not; workflow_runs.cancel_requested_at and workflow_step_runs.attempt are read through to_jsonb, so an older schema reads as no cancel and attempt 0
  api_client.py  # FairTier API HTTP client; proto3 JSON omits zero values, so read every scalar through _str/_bool/_int
tests/                # pytest test suite
  _patching.py        # What iceberg_stream.apply() does to dlt, undone after a test; every test that loads Iceberg uses it
  test_workspace_db_postgres.py  # marked `db`: workspace_db's SQL against a real Postgres at TEST_DATABASE_URL, skipped without it (README "Development")
  fixtures/rest_api/  # shared rest_api corpus (valid/, invalid/), vendored by workspace-api with the schema
scripts/apply-workspace-api-migrations.sh  # builds the `db` tests' schema from workspace-api's postgres/migrations at the tag in .workspace-api-version (CI's DB job)
scripts/vendor-workspace-api.sh  # vendors workspace-api's credential-binding fixture (tests/fixtures/credential_binding/) and published pipeline schema (src/dlt_worker/schemas/workspace_pipeline.schema.json) at the release tag in .workspace-api-version; CI fails on drift
scripts/dbt-read-check/  # Docker-based check that what the image's dbt writes reads the same in DuckFlight, Rill's DuckDB and PyIceberg, also after a PyIceberg delete and iceberg-maintenance; re-run on any dbt/driver bump
scripts/pg-merge-bench/  # Docker-based measurement of a Postgres sql_database pipeline under the chart's 640Mi/1-CPU limits: initial load, then incremental merges, with peak memory, how much of the Iceberg table each merge rewrote, and `verify` against the source; `run.sh three`: the 3-table load; the merge's cases (README "The merge"); spike.py/spike.sh: the standalone spike it was designed from (README "Spike"). Re-run the merge cases on any change to iceberg_merge.py or a pyiceberg/pyarrow/dlt bump
```

## CI/CD

- **CI**: GitHub Actions runs `ruff check`, `ruff format`, `ty check`, and `pytest` on push to master and PRs, and a DB job runs `pytest -m db` against a postgres:17 service migrated to workspace-api's schema at `.workspace-api-version` (locally: README "Development"); on master a separate job publishes a coverage badge to the `gh-pages` branch
- **Release**: Tag `v*` triggers Docker build + push to GHCR (linux/amd64 + linux/arm64). `pyproject.toml`'s `version` is the one source of the version (the image reports it as telemetry's `service.version`): bump it and `uv.lock` (`uv lock`) in a PR, merge, then tag that commit `v<version>`. `scripts/check_version.py` refuses a tag that differs (release.yml, before anything is built) and, in CI, a version below the newest `v*` tag
- **Python version**: `.python-version` is the one source; uv runs lint and tests on it, and CI fails unless every `FROM python:` in the Dockerfile is the same minor (Dependabot bumps the FROM only, so move both in its PR)
