# dlt-worker

[![CI](https://github.com/fairtier/dlt-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/fairtier/dlt-worker/actions/workflows/ci.yml)
[![Coverage](https://fairtier.github.io/dlt-worker/badges/coverage.svg)](https://github.com/fairtier/dlt-worker/actions)
[![License](https://img.shields.io/github/license/fairtier/dlt-worker)](LICENSE)

Worker that runs declarative data pipelines via [dlt](https://dlthub.com/), writing Iceberg tables to S3-compatible storage. Pipeline definitions come from local YAML files kept in sync by a git sidecar; the control plane poll carries only what those files cannot.

## How it works

1. Reads pipeline definitions from `$PIPELINES_DIR/pipelines/*.yaml` (a checkout kept in sync by a git sidecar); the file stem is the pipeline's name, and its `dlt_name` the key of its schedule state (see [Pipeline names](#pipeline-names)); an `id:` that is there but not a UUID (the only kind workspace-api writes) makes the file broken
2. Evaluates cron schedules (or manual triggers) to decide which pipelines to run; the worker owns `last_run_at` locally (`scheduler.json` in the state dir), so scheduling keeps working when the control plane is unreachable
3. Runs each due pipeline using [dlt](https://dlthub.com/) with Iceberg table format
4. Runs due workflows — linear sequences of pipelines and transformations (see [Workflows](#workflows))
5. Records every run in a local `workspace` Postgres database first when `WORKSPACE_DB_URL` is set (local-first mode), then reports results (rows loaded, errors) back to the control plane (best-effort)
6. Exposes a `/healthz` endpoint for Kubernetes readiness probes, gated on what it actually schedules from — the checkout (see below)

The control plane poll is still made every tick, but only manual ("Run now") triggers, the last-run watermark and source credentials are consumed from it — definitions, schedules, and enablement come from the files. Credentials are cached in memory only, so a pipeline whose credentials were seen at least once keeps running through a control plane outage.

As of 0.9.0 this is the only mode: `PIPELINES_DIR` is required, and the legacy poll-is-truth mode was retired together with the definition fields it read (`source_config`, `schedule`, `write_disposition`, `enabled`) — `GetPipelineConfigs` no longer returns them. Running 0.9.0 against a pre-shrink control plane is fine; the extra fields are ignored. Running an older worker against a shrunk one is not: it sees every pipeline as scheduleless.

Because of that split, `/healthz` no longer follows the poll (as of 0.9.0). An unreachable control plane costs triggers and run history while scheduled ingestion keeps firing, so the endpoint stays `200` and reports the outage as `"api_healthy": false` alongside `"mode": "files"`. What gates readiness instead is the checkout itself — a missing `$PIPELINES_DIR/pipelines` is the one state in which the worker has no schedule at all, and is the only `503` it returns. Only a readiness probe reads this, so an unready worker is reported, never restarted.

A manual "Run now" also outranks `enabled` on a **pipeline** (0.9.0): disabling stops the schedule, not a run someone just asked for, and the control plane already hands out a pending run for a disabled pipeline — so refusing it here left that run pending forever. This does not weaken file truth: the poll cannot carry an `enabled` flag at all, and the file's is what every other path reads. Transformations are deliberately stricter — disabled means never, by schedule, chain, or trigger.

When `AGE_KEY_FILE` additionally points at an [age](https://age-encryption.org/) identity file, source credentials are read from `pipelines/<name>.credentials.age` in the checkout (armored age ciphertext of the credentials JSON, encrypted to this worker's public key) and take precedence over polled credentials. A pipeline with a credential file then runs fully control-plane-independent — even a fresh worker process during an outage. A missing or undecryptable credential file degrades that one pipeline to polled/cached credentials. The companion `python -m dlt_worker.agekey <outdir>` command generates the keypair (used by the box seed job).

When `WORKSPACE_DB_URL` is set (local-first run recording), every pipeline and transformation run is written to that Postgres database — a `running` row before execution, the outcome after — and the control plane report becomes strictly best-effort (a few bounded retries, then kept for later — see "Undelivered final reports" below). The local row is the record; the central one is only a cache. A run picked up from a central "Run now" trigger reuses the trigger's run id locally, so the same run has one identity in both stores. **A pipeline, transformation or workflow run id executes at most once per worker database.** With a standalone database a served id can be one this worker has already run. The run finished here, but its final report never reached workspace-api (it is still in the outbox, or was dropped from it), so the API serves the id as pending again. Running it would load an append pipeline's rows twice. So before a pipeline, transformation or workflow runs under a served Run-now id, the worker checks its own record: the outbox first, then the id's row in the workspace database.

- **Finished** (`success`, `failed` or `cancelled`, workspace-api's terminal set): it is not run. Its final report goes to workspace-api again instead: the outbox's copy, with any local write it still owes, or else one rebuilt from the row. The API takes it over its pending row, announces the outcome once and stops serving the id. That resend satisfies the Run-now. It sends no "running" mark first. It makes one attempt besides the tick's own flush of the outbox, and a miss waits in the outbox. It adds `run.already_finished` (`dlt_worker.redelivered_from`: `outbox` or `workspace_db`) to the current span.
- **Still `running`**: this worker started the run and its end never landed, for example a crash, or a report that was dropped from the outbox. No live run can be behind it (one worker per database, runs inside the tick), so it is an orphan. It is not run again: the startup claim or the stale-run sweep below fails it and reports that (`run.already_started`).
- **Unknown**, because the database cannot be read: the Run-now waits for the next tick (`run.finished_check_failed`), so an outage cannot run an id twice either. Scheduled runs never reuse an id and keep running.

**Both waits are bounded,** as the outbox holds a workflow back for 10 attempts. An id the database cannot answer for in 10 of the ticks it is served, or a resend workspace-api refuses for good (`InvalidArgument` / `NotFound`) 10 times, is given up. That would otherwise come round every tick for good: the Run-now held back forever, or the same refused report rebuilt and sent every tick. Giving up reports the run `failed` once, through the outbox like any final report, with the reason in its error message: `not run: the workspace database could not say whether this run had already run on this worker …` or `not run again: it had already finished on this worker, but workspace-api refused its final report N times`. It logs one error and adds `run.given_up` (`dlt_worker.reason`) to the span. The report goes to the API only: the database row may hold the run's real outcome, and a `failed` end write would overwrite it. The API takes it over its pending row and stops serving the id. The id is never run.

**A report that is gone still counts.** Every kept final report leaves an empty marker, `$DLT_STATE_DIR/..run-reports-ran/<kind>-<run id>`. A workflow run under a served id writes its marker (fsynced) before its first step, because until its end it has no row the worker writes: a worker killed mid-workflow whose reports all missed would otherwise find the id still `pending` and load its steps again. The marker stays after the report leaves the outbox, whether it was delivered, refused for good or dropped by the bounds below, and is kept for 14 days. A served id with a marker, but no kept report and no finished row, is given up at once: `not run again: this worker already started it (or gave it up), and no final report of it is kept any more`. This is what stops a rerun where no row says how the run ended. That is a workflow run on a box (the API's own database shows the served id `pending`), or any run without a workspace database. The wait counts above are kept in memory, so a restart starts them again. The marker is on the volume, so a restart never runs an id that ran.

Each of these is logged as a warning once per id, however many ticks it comes round. The old run is not this tick's run, so nothing about it is booked into the tick. If the config was due for another reason as well (its cron, a chain after a pipeline that succeeded this tick, or a workflow step), that reason gets a run of its own under a new id.

On a box the database is workspace-api's own, and the API serves only `pending` rows, so the database check finds nothing and the run goes ahead as before. (Only an outbox entry can stop one there: a run whose start and end writes and reports all missed while the database was down. Its kept report is then sent again instead of the run going again.) A start write can still find the row finished after the check found it not, because another writer finished it in between (workspace-api's archive of a deleted pipeline fails its pending runs). Then nothing runs, nothing is sent and nothing is booked (`run.finished_meanwhile`), and a workflow step on it runs under a new id instead. The `running` row itself never lands on a finished run.

Workflow run ids follow the same rule. The outbox is checked first: a workflow's final report is kept there until the API takes it, also once the workflow is no longer held back (see "Undelivered final reports"). Then the `workflow_runs` row and its step rows are checked, where the database has them (workspace-api's own; a standalone store has no workflow tables, and there the outbox and its markers alone answer). A finished workflow run's report is sent again, rebuilt from those rows. Its steps are not loaded again. A `running` row waits for the startup claim or workspace-api's stuck-run sweep. An unknown one waits a tick, with the same events, logs and bounds as above. A workflow whose cron is due as well runs under a new id.

**Run start vs. schedule baseline.** Everything in a tick runs one after another, so a run queued behind a long one starts long after the tick did. Each pipeline and transformation run — standalone or as a workflow step — stamps its own start, and the local `running` row, the central "running" mark and the final report all carry that one value (across retries too), so durations are honest and the stuck-run sweep, which ages rows from `started_at`, cannot fail a short run for the time it waited. The schedule baseline is the tick's time instead: `scheduler.json`'s `last_run_at` and the failure backoff record the tick that admitted the run, so an hourly pipeline queued behind a 20-minute one still fires on the hour.

The worker never migrates that schema (it's owned by the deployment) and writes explicit column lists only, and it finalizes its own orphaned `running` rows (a crashed worker's leftovers) itself:

- **At startup, all of them, whatever their age.** A worker that has just started has nothing in flight — runs execute synchronously inside a poll tick, their subprocesses die with the container, and the chart runs one worker per workspace database — so every `running` pipeline or transformation row is dead. Waiting would not be harmless: the API's `TriggerPipeline` answers Run now with the oldest pending-or-running run, so a dead `running` row would swallow every Run now (and read "running" in the Console) for hours. The rows are failed `worker restarted mid-run` in one atomic `UPDATE … RETURNING` per table, then each is reported once through `ReportPipelineRun` / `ReportTransformationRun` — the same report a run failing any other way sends, so the API raises its usual failure notification and a standalone store's central row is finalized too. One attempt each, never a stalled startup; a report that misses waits in the outbox (below) and goes out with a later tick. A run whose real final report the outbox still holds is not claimed: its row reads `running` only because that report has not landed yet, and it goes out first. A row the API's stuck-run sweep failed first is no longer `running`, so it is neither claimed nor reported twice. This happens before the workflow orphans are failed (see "Crash safety" under Workflows), so an interrupted step's own run already reads `failed` when the workflow's failure goes out.
- **Hourly, between ticks, those older than 2 hours** — a backstop for a startup claim that could not reach the database. These are reported the same way as the startup claim's (and kept in the outbox if the API is down), so they raise the usual failure notification too; failed in SQL alone they would fail in silence, before the API's own sweep could see them. Runs the outbox holds are left alone here as well. The 2 hours is not a limit on run length (a run may take `PIPELINE_RUN_TIMEOUT_SECONDS` per attempt); it is only a margin against the single-worker invariant being broken. The sweep never fires while this worker has a run in flight, because it runs only between poll ticks.

Should the invariant be broken anyway (a second worker on the same database), a live run's end write is an upsert of its real status and overwrites `failed`.

**Undelivered final reports.** On 2026-12-25 a node memory stall cut the worker off from both workspace-api and Postgres while a dbt run failed: the worker knew the outcome, neither the local end write nor the three central attempts got through, and the outcome was dropped. The run stayed `running` until a sweep could only guess "never reported". Now every final report (pipeline, transformation, workflow, and the failures the startup claim and the stale sweep write) goes into an outbox on the worker's own volume *before* either write is tried, keyed by kind and run id, and leaves it once the local end write and the API report have each landed or been refused for good. What is left is sent again at startup (before the orphan claims) and at the start of every tick, least recently tried first; within one flush, the first transient miss of a store stops that store's turn, so a down API costs one timeout per tick, not one per report, and a single report the API keeps failing (with an error it does not call permanent) goes to the back instead of blocking the rest. Both writes are upserts on the run id, so a resend is safe also after a sweep failed the row meanwhile; the API announces each outcome of a pipeline or transformation run once (failures since workspace-api 0.82.0, successes since 0.84.0), so the real outcome is announced unless it is the failure a sweep already announced; a workflow run's failure is announced once since 0.84.0, and a workflow's success never (its steps' runs announce theirs). Refused for good means `InvalidArgument` / `NotFound` from the API (the pipeline or transformation is gone), or a row the database refuses for its content (SQLSTATE classes 22 and 23): the other store's write still goes out, that one is not retried. The sweeps are left with what they are for: a worker that died mid-run. One case stays: a report dropped by the bounds while it still owed only the local write leaves the local row `running`, and the startup claim or the sweep then fails it and reports that — with a standalone store, over the outcome the API already had. Every other database error (no connection, a missing table, a missing grant) counts as transient, so a misconfigured database keeps the local writes queued until the age bound.

- **Where:** `$DLT_STATE_DIR/..run-reports/<kind>-<run id>.json`. `/dlt-state` is the worker's PVC, so a pod restart keeps it; the leading `..` matches the `..*` line of the state repo's seeded `.gitignore`, so the snapshot sidecar never commits a report. Losing the PVC loses the outbox, and the sweeps cover those runs as before. A directory that cannot be written degrades to an in-memory outbox (a restart then loses it) with an error log. Beside it, `..run-reports-ran/` holds the empty per-run markers described in the local-first section, at most 5,000 and none older than 14 days.
- **Bounded:** at most 500 reports, 64 MiB in all, none older than 7 days; the oldest go first, each with an error log and a `run_report.dropped` event. Files are written atomically (temp file, fsync, rename), mode 0600.
- **Contents:** exactly what the API is sent — ids, status, times, counts, the error message (already scrubbed at the source), dbt's per-node results, run warnings. No credential is part of any report.
- **Workflows** keep holding back a workflow whose last final report is still undelivered (the server may still show that run pending), but only for 10 failed attempts. After that the workflow's cron runs again while the report is still sent until it lands. The served id of that run never runs again: its kept report is what goes out (see the local-first section above). Combined with the definition checkout and age credential files, ingestion, scheduling, and run history all keep working with no control plane at all.

## Quick start

```bash
docker run --rm \
  -e CUSTOMER_SLUG=acme \
  -e FAIRTIER_API_URL=https://api.example.com \
  -e LAKEKEEPER_URL=https://lakekeeper.example.com \
  -e AWS_ACCESS_KEY_ID=... \
  -e AWS_SECRET_ACCESS_KEY=... \
  -e AWS_ENDPOINT_URL=https://s3.example.com \
  -e AWS_REGION=us-east-1 \
  -e S3_BUCKET=my-data-lake \
  -e PIPELINES_DIR=/pipelines \
  -v "$PWD/checkout:/pipelines:ro" \
  ghcr.io/fairtier/dlt-worker:latest
```

## Configuration

All configuration is via environment variables.

### Required

| Variable                | Description                                                          |
|-------------------------|----------------------------------------------------------------------|
| `CUSTOMER_SLUG`         | Customer identifier sent to the control plane                        |
| `FAIRTIER_API_URL`      | Base URL of the control plane API (Connect/JSON)                     |
| `LAKEKEEPER_URL`        | URL of the [Lakekeeper](https://lakekeeper.io/) Iceberg REST catalog |
| `AWS_ACCESS_KEY_ID`     | AWS (or S3-compatible) access key                                    |
| `AWS_SECRET_ACCESS_KEY` | AWS (or S3-compatible) secret key                                    |
| `AWS_ENDPOINT_URL`      | S3 endpoint URL (e.g. `https://s3.amazonaws.com`)                    |
| `AWS_REGION`            | S3 region (e.g. `us-east-1`)                                         |
| `S3_BUCKET`             | Target S3 bucket for Iceberg data                                    |
| `PIPELINES_DIR`         | Checkout root holding the `pipelines/*.yaml` definitions the worker schedules from (required since 0.9.0) |

### Optional

| Variable                    | Default      | Description                                                                           |
|-----------------------------|--------------|---------------------------------------------------------------------------------------|
| `POLL_INTERVAL_SECONDS`     | `60`         | Seconds between control plane polls                                                   |
| `DLT_STATE_DIR`             | `/dlt-state` | Directory for dlt pipeline state (mount a volume for persistence)                     |
| `HEALTHZ_PORT`              | `8080`       | Port for the `/healthz` HTTP endpoint                                                 |
| `PIPELINE_MAX_RETRIES`      | `2`          | Max retry attempts per pipeline on failure. Since 0.16.0 each retry re-reads the pipeline's definition from the checkout and re-polls its credentials first, so a fix saved while the run was failing is picked up by the next attempt instead of being repeated against — the checkout syncs on its own ~1-minute cadence, which the backoff is long enough to cross |
| `PIPELINE_RETRY_BASE_DELAY` | `30`         | Base delay in seconds for exponential backoff                                         |
| `SNAPSHOT_URL`              | _(empty)_    | URL to trigger a state snapshot sidecar after each pipeline run (disabled when empty) |
| `AGE_KEY_FILE`              | _(empty)_    | Path to the age identity file for decrypting `pipelines/*.credentials.age`; unset = credentials come from the poll only |
| `WORKSPACE_DB_URL`          | _(empty)_    | Postgres DSN of the local `workspace` database for local-first run recording — every run is recorded there first and the control plane report becomes best-effort (bounded retries); unset = central-only reporting |
| `PG*` (libpq)               | _(empty)_    | libpq's own variables (`PGPASSWORD`, `PGUSER`, `PGSSLMODE`, …) fill only the parameters `WORKSPACE_DB_URL` leaves out. At startup the worker takes every `PG*` variable out of its environment (as libpq and child processes see it; a variable libpq has no parameter for is dropped with a warning naming it) and keeps them for that one connection, so a pipeline's or source test's PostgreSQL connection string never picks up the worker's database password (libpq would fill it in for a URL without one, for any host). |
| `ICEBERG_LOAD_CHUNK_ROWS`   | `200000`     | Rows per chunked Iceberg append — bounds peak memory during the load stage so large loads stream instead of materializing in RAM; `0` restores dlt's load-everything behavior. This is a real ceiling as of 0.8.0: before it, a source batch whose tail left a partial buffer let the next chunk reach `2×` this value (observed 298,963 against a nominal 200,000) |
| `ICEBERG_LOAD_COMMIT_EVERY` | `20`         | Commit the streamed Iceberg load every N appends — PyIceberg holds each appended data file's metadata in the open transaction until commit, so across hundreds of chunks that alone can OOM a small worker; `0` keeps a single atomic commit at the end. Extra snapshots are reaped by the maintenance CronJob's snapshot expiry |
| `ICEBERG_CREDENTIAL_REFRESH_SECONDS` | `900` | Re-open the Iceberg table once its storage credentials are this old. With credential vending the catalog mints temporary S3 credentials and PyIceberg never renews them (the response carries no expiry to renew against), so a load that outlives them fails on a metadata write with `ACCESS_DENIED`/`SIGNATURE_DOES_NOT_MATCH` — which dlt retries as transient, restarting a `replace` from zero, forever. Only takes effect at an interim commit, so it needs `ICEBERG_LOAD_COMMIT_EVERY > 0`; `0` disables. A [merge](#merge) re-opens at file boundaries instead, whatever `ICEBERG_LOAD_COMMIT_EVERY` is |
| `MERGE_KEY_BUDGET_MIB`      | `64`         | Key bytes per pass of a [merge](#merge) when the container has no cgroup memory limit; with one, the budget comes from what the cgroup has left |
| `DATA_WRITER_CHUNK_ROWS`    | `100000`     | Rows per parquet row group for dlt's intermediate extract/normalize files (sets the global `DATA_WRITER__ROW_GROUP_SIZE`) — bounds peak memory *before* the load stage, since normalize rewrites one row group at a time; `0` restores dlt's default (unbounded row groups) |
| `PIPELINE_SUBPROCESS`       | `1`          | Run each pipeline in a short-lived spawned subprocess so the memory a big run leaves behind (Arrow buffers, dlt caches) is returned to the OS at process exit, and an OOM kill takes down the run — reported as a failed run — instead of the worker; `0` runs pipelines in-process (pre-0.3.0 behavior) |
| `PIPELINE_RUN_TIMEOUT_SECONDS` | `21600`   | Wall-clock limit for one pipeline run attempt — on expiry the run subprocess is killed and a failed run is reported, so a source stuck in a read can't wedge the poll loop forever; only enforced in subprocess mode; `0` disables |
| `TRANSFORMATION_RUN_TIMEOUT_SECONDS` | `7200` | Wall-clock limit for one dbt run — a model querying the warehouse has no timeout of its own; on expiry the run's whole process group is killed, dbt included; `0` disables |
| `SOURCE_TEST_POLL_SECONDS`  | `10`         | How often to claim queued source tests ("Test connection" in the Console) between config polls — much shorter than `POLL_INTERVAL_SECONDS` because a person is watching a spinner. `0` disables source tests |
| `WORKFLOW_CANCEL_POLL_SECONDS` | `15`     | While a workflow step runs (or waits to retry), how often to send its workflow run's current report again to learn of a [cancel](#cancelling-a-run); `0` turns the mid-step check off, and a cancel then takes effect once the step in flight has ended |
| `SOURCE_TEST_TIMEOUT_SECONDS` | `60`       | Wall-clock limit for one probe. A test that has not answered in a minute has answered: the source is not reachable from this box. Only enforced in subprocess mode; `0` disables |
| `SOURCE_TEST_SUBPROCESS`    | `1`         | Run each probe in a short-lived spawned subprocess. A probe opens exactly the connections a wrong config makes hang; `0` runs it in the poll loop |
| `DBT_DUCKDB_MEMORY_LIMIT`   | `512MB`      | DuckDB `memory_limit` for a dbt run. Unbounded, DuckDB sizes its buffer manager from *host* RAM — which on a single-node box is everyone else's RAM too; bounded, it spills instead. Empty leaves DuckDB's default |
| `DBT_DUCKDB_TEMP_DIR`       | _(empty)_    | Where DuckDB spills past that ceiling; empty = the run's temp dir, so a killed build leaves no spill behind |
| `DBT_DUCKDB_MAX_TEMP_SIZE`  | `4GB`        | Cap on that spill, so a runaway model exhausts neither RAM nor the box's disk. Empty leaves DuckDB's default (90% of the filesystem) |
| `DBT_DUCKDB_THREADS`        | `2`          | DuckDB's own thread count for a dbt run. Left alone DuckDB takes the host's core count, and each thread holds its own scan and writer state — enough, on a many-core host, to run a tightly bounded build out of memory. Not the profile's `threads:`, which is dbt's model concurrency. Empty leaves DuckDB's default |
| `DBT_S3_UPLOADER_MAX_FILESIZE` | `1GB`     | Sizes httpfs's S3 multipart part buffer (this ÷ 10000), one per file being written. DuckDB's default (`800GB`) makes it 76.5 MiB per Iceberg data file; `1GB` clamps it to 5 MiB. Applied with `SET GLOBAL` from an `on-run-start` hook, because a profile `SET` of it does not reach dbt's statements. Empty leaves DuckDB's default |
| `DBT_ICEBERG_ROW_GROUP_SIZE` | `122880`   | Rows per Parquet row group in the Iceberg tables dbt creates, set as their `write.parquet.row-group-size` (see [Transformations](#transformations-dbt)). Without it DuckDB 2.0 holds a 128 MB row group per writer in memory. Empty keeps dbt's own `duckdb__create_table_as` and that default |
| `DBT_STAGE_CREATE_TABLES`   | `0`          | `1` builds `lake` tables with a CTAS in place (`stage_create_tables`) instead of an empty `CREATE` followed by `INSERT` |
| `DBT_RUNNER_ADDR`           | _(empty)_    | `host:port` of the container that runs dbt (see [Keeping dbt away from the secrets](#keeping-dbt-away-from-the-secrets)). Empty runs dbt in the worker's own container |
| `DBT_CATALOG_TOKEN_FILE`    | _(empty)_    | File with dbt's own catalog token (see [A token for dbt](#a-token-for-dbt)). When set, dbt uses only this token, never the `OIDC_*` client |
| `DBT_RUN_MODE`              | _(empty)_    | `pod`: every dbt run gets a Job of its own (see [A pod per run](#a-pod-per-run)); takes precedence over `DBT_RUNNER_ADDR`; `container` or empty: as before; anything else stops the worker. The other `DBT_RUN_*` variables are described there |
| `DBT_DUCKDB_HOME`           | `/opt/dbt-duckdb` | Directory whose `.duckdb/extensions` holds the extensions baked for dbt's DuckDB; a run's `HOME` links to it |
| `PIPELINE_DUCKDB_MEMORY_LIMIT` | `512MB`   | DuckDB `memory_limit` for a `duckdb`-source extraction — same reasoning as the dbt bound, and safe to keep tight because the extraction streams batches out rather than materializing. It also sets the thread count: one per 64 MiB of it, at most one per core, so a spilling sort spills instead of running out of memory (512MB gives 7). Empty leaves DuckDB's default |
| `PIPELINE_DUCKDB_TEMP_DIR`  | _(empty)_    | Where a `duckdb`-source extraction spills past that ceiling; empty = a per-pipeline directory under the system temp dir, wiped on the next run |
| `PIPELINE_DUCKDB_MAX_TEMP_SIZE` | `4GB`    | Cap on that spill. Empty leaves DuckDB's default |
| `DUCKDB_EXTENSION_DIR`      | _(empty)_    | Where the `duckdb` source type finds its extension binaries; the image bakes its supported set there at build time. Empty = DuckDB's default directory. Nothing is installed at run time: an extension missing there fails the run |
| `OIDC_CLIENT_ID`            | _(empty)_    | OIDC client ID for Lakekeeper catalog auth **and** FairTier API bearer auth           |
| `OIDC_CLIENT_SECRET`        | _(empty)_    | OIDC client secret for Lakekeeper catalog auth **and** FairTier API bearer auth       |
| `OIDC_TOKEN_URL`            | _(empty)_    | OIDC token endpoint for Lakekeeper catalog auth **and** FairTier API bearer auth      |
| `LAKEKEEPER_WAREHOUSE`      | `default`    | Lakekeeper warehouse name                                                             |
| `TRANSFORM_REPO_URL`        | _(empty)_    | HTTPS clone URL of the hosted dbt repo (used when a transformation has no repo of its own) |
| `TRANSFORM_GIT_USERNAME`    | _(empty)_    | Git username for the hosted dbt repo                                                  |
| `TRANSFORM_GIT_TOKEN`       | _(empty)_    | Git token for the hosted dbt repo                                                     |

**One table at a time.** A run loads the tables of a load package one after another: as of 0.26.0 the worker sets dlt's `load.workers` to 1 before every `run()` (both `LOAD__WORKERS` and the pipeline-scoped `<PIPELINE>__LOAD__WORKERS`, so neither the environment nor a config file widens it), and dlt then runs its load jobs on the main thread. dlt's default of 20 loads the tables side by side in one process, each with its own chunk of Arrow data and writer state, so the bound `ICEBERG_LOAD_CHUNK_ROWS` sets held per table, not per run: a `sql_database` pipeline of three 1M-row tables was OOM-killed at the dlt chart's 640Mi, and loads with one worker (`scripts/pg-merge-bench`, "Several tables in one pipeline"). The cost is time: the tables no longer overlap.

**Schema changes between runs.** The streamed load evolves the table with the data's schema, the columns the table does not have yet made nullable (at any depth: a new field inside a struct the table has too); a column or nested field it has is passed as the data has it, so a required one stays required. A refused evolution fails the run at once instead of being retried. PyIceberg's `union_by_name` adds a non-null field as a *required* column, which Iceberg refuses on a table with rows, so before 0.26.0 a table first loaded without dlt's `_dlt_load_id`/`_dlt_id` (the `pyarrow` backend, or any Arrow source) failed every later run that brought them (`cannot add required column: _dlt_load_id`), as switching the `sql_database` backend to `sqlalchemy` does. Columns the table has and the data lacks are made optional, as before. Both directions of that switch load with `append`, `replace` and, from 0.27.0, `merge`, which evolves the table the same way. Each chunk is cast with the table in hand, so a `binary` column keeps the fixed or variable length the table has: from dlt 1.34 a `binary` column with a precision is variable-length in Arrow, and Iceberg can neither evolve nor write across the two.

### OpenTelemetry

Telemetry is configured with the [standard OTel environment variables](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) — the worker mirrors none of them into its own config.

| Variable                       | Default      | Description                                                                                     |
|--------------------------------|--------------|-------------------------------------------------------------------------------------------------|
| `OTEL_EXPORTER_OTLP_ENDPOINT`  | _(empty)_    | OTLP/HTTP collector base URL (e.g. `http://otel-collector:4318`). **This is the on switch**: unset = no SDK is installed at all and instrumentation is a no-op |
| `OTEL_EXPORTER_OTLP_HEADERS`   | _(empty)_    | Extra OTLP headers, e.g. authentication for a hosted collector                                  |
| `OTEL_SERVICE_NAME`            | `dlt-worker` | Service name on every span and metric                                                           |
| `OTEL_RESOURCE_ATTRIBUTES`     | _(empty)_    | Extra resource attributes (`k8s.namespace.name=…,deployment.environment=…`)                     |
| `OTEL_METRIC_EXPORT_INTERVAL`  | `60000`      | Metric export interval in ms                                                                    |
| `OTEL_TRACES_SAMPLER`          | `parentbased_always_on` | Sampler; a run trace is a handful of spans, so sampling is rarely worth it            |
| `OTEL_SDK_DISABLED`            | `false`      | Kill switch — `true` disables export even with an endpoint configured                           |

See [Observability](#observability) for what is emitted.

## Supported source types

The control plane provides pipeline configurations that specify one of these source types:

- **`sql_database`** -- Reads from SQL databases (PostgreSQL, MySQL, etc.) via [dlt's sql_database source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/sql_database). Supports incremental loading with cursor-based tracking. The connection comes one of two ways, never both (from 0.37.0, workspace-api 0.80.0): `host`, `username` and optionally `port`, `database`, `sslmode` in `source_config` with the credentials `{"password": ...}`, the URL built with escaping (`pgurl.sql_database_url`; `host` is one host name or IP, never a libpq host list), or no connection field and a whole `connection_string` credential. A mix, a password without `host` or a connection string beside it, fails the run before it connects. `backend` (optional): `sqlalchemy` or `pyarrow`, how rows are read. Absent means `sqlalchemy`, permanently, whatever dlt's own config says: a table keeps the column types its first backend gave it, so the default can never move under a pipeline. `pyarrow` extracts ~9.5 times faster and adds no `_dlt_load_id`/`_dlt_id` columns. A table can be switched between the two in either direction, `merge` included (see [Merge](#merge)). Anything else fails the run before it connects.

  **Chunks are sized by bytes**, from the memory the worker's container has left, not by a fixed row count (`src/dlt_worker/sql_chunks.py`). A chunk being read holds its rows as Python objects, the driver's copy and the converted chunk: at dlt's default of 50,000 rows a 65-column table (~1.2 KB a row in Postgres) held 820-920 MiB, over the 640Mi a worker gets, and was OOM-killed in extract with either backend. The worker reads a first chunk of 100 rows, measures a sample of every chunk's rows (`sys.getsizeof`) and sizes the next one so that the rows times a measured factor (3 for `pyarrow`; 6 for `sqlalchemy`, whose normalize reads each chunk back as dicts) fit the budget: `memory.max` minus the cgroup's anonymous memory when the first table starts, minus 160 MiB for the rest of the run, shared by the tables dlt reads at once (`EXTRACT_CHUNK_BUDGET_MIB`, default 256, outside a cgroup limit). On the bench a narrow table keeps 50,000-row chunks; the 65-column one gets ~20,000 rows with `pyarrow`, ~10,000 with `sqlalchemy`. `chunk_size` (optional, a positive integer) is the most rows a chunk may have, dlt's 50,000 (or dlt config) when absent: kept when it fits, lowered with a warning in the run's log when it does not. dlt's writers hold up to 5,000 rows before they write, which for a table of large rows is more than a chunk: for the run the extract writes every chunk as it arrives (`buffer_max_items` of 1 in the `sources` section), so the `sqlalchemy` backend's file has a line a chunk, and normalize, which reads such a line at once, buffers no more rows than the smallest chunk; both are put back after the run. After the last table the worker hands the chunks' memory back (`memory.release_memory`) before normalize starts. Not used by the worker, and different under its loader: dlt's native Arrow readers (none for Postgres) and `add_limit`, which counts chunks.
- **`rest_api`** -- Reads from HTTP/REST APIs via [dlt's rest_api source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api). `source_config` **is** a dlt `RESTAPIConfig` in JSON (`client`, `resources`, `resource_defaults`), handed to dlt whole; credentials are `{"secrets": {"<name>": "<value>"}}`, referenced from the config as `{"$secret": "<name>"}`. See [The rest_api format](#the-rest_api-format).
- **`filesystem`** -- Reads files from S3-compatible storage via [dlt's filesystem source](https://dlthub.com/docs/dlt-ecosystem/verified-sources/filesystem). `bucket_url` must be a URL with one of the schemes `s3`, `s3a`, `r2`, `gs`, `gcs`, `az`, `abfs`, `http`, `https`; `file://` and bare paths are refused, since they would read the worker's own disk. Only `s3`/`s3a` (with S3-style keys) and `http(s)` work today: the image ships no GCS or Azure filesystem and passes S3 credentials only, so the other schemes pass this check and then fail the run.
- **`duckdb`** -- Reads through a [DuckDB extension](https://duckdb.org/docs/stable/core_extensions/overview) and streams Arrow batches into the normal dlt load path. Config: `extension` (the image bakes `mysql`, `mssql`, `pdf`, `webbed`, `gdrive` (a `gdrive://` virtual filesystem for the readers), and the `httpfs` helper, loaded for every source; besides those, only what the `duckdb` wheel links in statically (`json`, `parquet`, `icu`, `core_functions`). Any other name fails the run before anything connects: nothing is installed or autoloaded at run time) or `extensions` (a list, for when one extension's reader has to run over another's filesystem: `["gdrive", "pdf"]` reads a PDF in Google Drive, because DuckDB autoloads no community extension's functions — ordered, the first is the ATTACH `TYPE` and a secret's default type). Exactly one of the two, never both. `attach` (optional ATTACH template with `{placeholder}`s, attached read-only as `src`), `tables` (required; each with `name`, optional `query` defaulting to `SELECT * FROM src."<name>"` and refused before anything runs unless DuckDB parses it as one read (SELECT in any form: WITH, FROM-first, VALUES, PIVOT, ...; a trailing `;` or comment is fine; a `WITH` clause that writes, such as `COPY` or `INSERT`, is refused too, and so are functions that write, change the engine, hand out secrets or run SQL from a string (`mssql_scan*`, `mssql_exec*`, `mysql_query`, `mysql_execute`, `write_blob`, `remove_file`, `move_file`, the `pdf_*` tools that take an output path, `query`, `enable_logging`, `duckdb_secrets`, …; the list is `_WRITE_FUNCTIONS` in `duckdb_source.py`, and the image build fails if a baked extension adds a function that is classified neither as a read nor a write) — `mssql_scan` and `mysql_query` write even through the read-only `src`, so a source's tables are read as `src.<table>`), optional `cursor_column`/`initial_value` for incremental loading, optional `primary_key` for merge). Credentials: `attach_params` (fills the ATTACH `{placeholder}`s) and/or `secret` (rendered as a DuckDB `CREATE SECRET`, `type` defaulting to the extension name). Extensions open a file named in a secret or connection-string parameter themselves, before the lock below (gdrive's `KEY_FILE`, mssql's `krb5_*file`, mysql's `ssl_*`), so before anything connects the options known to read a file or start Kerberos are refused by name wherever they appear (mysql `ssl_*` and `socket`, mssql `krb5_*`, `authenticator`, integrated/trusted auth; `ssl_ca` may name the system CA bundle), and so is a local path as the value of any other parameter but the opaque credentials (`password`, `*_token`, `*_secret`, ...). Give a key's content, not a path to it. Extraction runs in a bounded in-memory DuckDB (`PIPELINE_DUCKDB_*` knobs) that spills to disk rather than growing. Once the extensions are loaded, the secret created and the source attached, that DuckDB is locked: no local file is readable but its own spill directory and the CA bundle (so not the worker's environment or files), remote reads go only through `http(s)://`, the object-store schemes and `gdrive://`, and a query cannot change a setting, load an extension or reopen external access. The worker's own storage keys, which httpfs picks up from `AWS_*`, are cleared before the lock: an object-store read is signed only with the keys the pipeline's own `secret` names. What stays open is the network: an `http(s)://` read reaches whatever the worker pod can reach. All of this keeps a query away from the worker's files and keys, not from the source: the checks are a guard, and the boundary is the database user in `attach_params`/`secret`. Give the source a user that can only read what the pipeline should load; with that user, a query that slips past the checks still cannot change the source. That DuckDB is the image's `duckdb` wheel, 2.x since 0.24.0, so a `query` is DuckDB 2.0 SQL: a few 1.5 expressions now mean something else or fail (`~`, `!`, `X'…'` literals, lambdas with `->`; the [migration guide](https://duckdb.org/docs/2.0/operations_manual/migration) has the list).
- **`google_sheets`** -- Reads spreadsheet ranges via the [Google Sheets API v4](https://developers.google.com/sheets/api) (read-only scope). Config: `spreadsheet_url_or_id` (required), `range_names` (optional -- tab names, `Tab!A1:D` ranges, or named ranges; defaults to every tab). Credentials: exactly one of `oauth` (a `{client_id, client_secret, refresh_token}` delegated-user grant from the "Sign in with Google" flow — the FairTier API injects the central client pair before serving) or `service_account_key` (a GCP service-account key JSON; share the spreadsheet read-only with the key's `client_email`). The first row of each range is used as the header row; one table is loaded per range.

**Unknown keys are refused.** Before every run and every "Test connection",
a `source_config` of any type but `rest_api` (which has its own schema, below)
is checked against workspace-api's published pipeline schema
(`src/dlt_worker/schemas/workspace_pipeline.schema.json`, its
`source_config.<type>` part; [`source_config_check.py`](./src/dlt_worker/source_config_check.py)).
Each source type takes exactly the keys this worker reads for it, so a key
the schema does not name, at any depth (`sql_database`'s `schema`, a `sql_database`
table's `primary_key`, a misspelt `file_glob`), fails the run before anything
connects, with the key in the message. Only keys are checked here; values
stay the builders' to check, as listed above (the worker takes some values the
workspace's schema does not, such as a DuckDB extension linked into its
wheel). A `sql_database` test reads the default schema, as its runs do.

The schema is vendored with the credential-binding fixture, at the
workspace-api release in `.workspace-api-version`, by
`scripts/vendor-workspace-api.sh`; CI re-fetches both and fails on drift.

**A pipeline file needs `enabled: true` or `enabled: false`**, as
workspace-api's schema requires: a file without it, or with another value
(`enabled: "false"` is a string), is skipped as broken rather than run on its
schedule. A blank `schedule` is none.

**A schedule is held to workspace-api's cron rule, not croniter's** (0.40.0,
`cron_schedule.py`): five fields, each a bare `*` or a list of `*/N`, values and
ranges with an optional `/N`, month and weekday names in any case
(workspace-api's README, "One schedule rule"). croniter also reads `@daily`, a
seconds or year field, `L`, `#` and `?`, all of which workspace-api refuses, so a
file it refused for its schedule used to run here anyway. The rule is the
`schedule` pattern of the vendored pipeline schema, plus the one check a pattern
cannot state (a range that runs backwards, `6-2`). The worker refuses what the
rule refuses and never reads a refused form its own way; what croniter reads
otherwise than the rule means reaches it in the rule's meaning: a number with
leading zeros as the plain number, a range whose ends are one value (`3-3`,
`nov-11`), which croniter reads as `*`, as that value, and a field of `*/1` as
`*`.

The rule exists so that this worker and the Console's preview fire and show the
same times. Two restricted day fields match on either (`*/N` counts as
restricted; Vixie cron requires both when one starts with `*`). Since croniter 8
that includes a day field written to cover every value: `0 0 */5 * 0-6` fires
every day, as the preview shows it. A field of `*/1` stays `*`, so
`0 0 */3 * */1` is every third day. The forms the two read differently are
refused by workspace-api from 0.108.0 and by this worker from 0.44.0, which
vendors that rule: a `*` inside a list (`0 0 */3 * *,1` fired every third day
here and previewed as every day), a step after a single value (`3/1`: croniter
ends it at Saturday, the preview at Sunday; `7/2` fired on four weekdays here and
previewed as Sundays) and a signed number (`+5`, which the
Console never took and this worker read as `5`). `tests/test_cron_schedule.py`
holds a table of next runs that the Console's `src/lib/cron.test.ts` holds too;
a croniter upgrade that reads one of them otherwise fails there.

A pipeline file with a refused schedule is skipped as broken; a
transformation's or workflow's from the API is not due, with a warning naming
the rule. workspace-api keeps a row saved before its form was refused (reading
is not saving), lists it in MCP `workspace_status` under `attention`, and
refuses its next save until the schedule is fixed; until then it does not fire
here.

### Where a credential may go

A credential is only ever sent to the destination it was saved for, whatever the
pipeline's file in the repository says. A push to the `pipelines` repository can
change a definition without going through workspace-api, which refuses to keep
stored credentials for an edit that sends them elsewhere; so before every run the
worker checks again ([`credential_binding.py`](./src/dlt_worker/credential_binding.py)):

| Source | Bound to | How |
| --- | --- | --- |
| `rest_api` | the origins of `base_url` and `access_token_url` | `origins` in the credentials ([The rest_api format](#the-rest_api-format)) |
| `filesystem` (also a Console file upload) | `bucket_url`; `file_glob` stays inside it | `destination` in the credentials and in the poll |
| `duckdb` | `attach`, the extensions, each table's `query` | `destination` in the credentials and in the poll |
| `sql_database`, connection in `source_config` | `host`, `port`, `database`, `username`, `sslmode` | `destination` in the credentials and in the poll |
| `sql_database`, `connection_string` credential | nothing to bind: host, port and database are in `connection_string`, and nothing in `source_config` reaches the connection | |
| `google_sheets` | nothing to bind: requests go to the Sheets API whatever `spreadsheet_url_or_id` holds | |

workspace-api (0.50.0 and later) derives the destination from the saved
definition and serves it twice: as `destination` inside a `filesystem` or
`duckdb` credential (in the poll and in the `.credentials.age` file it renders),
and as `credentialDestination` in the poll record, also when it serves no
credentials:

```json
{"access_key_id": "…", "secret_access_key": "…", "endpoint_url": "…",
 "destination": {"source_type": "filesystem", "bucket_url": "s3://bucket/prefix/"}}
{"attach_params": {…},
 "destination": {"source_type": "duckdb", "attach": "host={host} …",
                 "extensions": ["mysql"], "queries": ["", "SELECT * FROM src.items"]}}
```

`extensions` lists the configured names in order, each once; `queries` has one
entry per table, `""` where the table uses the default query. A filesystem
source's endpoint is in the credentials, so it is bound already; a `file_glob`
must stay inside `bucket_url` (no leading `/`, no `..`, no URL), since dlt joins
it onto the bucket and a leading `/` would replace it. A run whose definition
differs from either destination fails before anything is built, naming what
moved (`filesystem: the credentials of this pipeline were saved for bucket_url …;
its bucket_url now is …`); enter the credentials again in the Console to use
them there. The check is skipped when the run uses no credentials (none stored,
or a public `http(s)` `bucket_url`). `destination` is an address and queries,
not a secret, so error messages are not scrubbed of it.

The poll's destination is what checks a file with no `destination` of its own:
one rendered before 0.50.0, one workspace-api cannot read (a pipeline imported
from the repository), or an older file pushed back from the repository's
history. For a source type without a binding the poll serves only the saved
`source_type`, so a definition switched to `filesystem` or `duckdb` next to an
older credential file of that type is refused too. The last destination each
pipeline was served is kept in memory, like its credentials, for while
workspace-api is unreachable. With neither destination the run is refused:
that is a file with no binding for a pipeline the poll does not list (disabled
or deleted there), one workspace-api created from a file in the repository and
nobody has entered credentials for since (it serves no destination for those),
or a worker that has not reached a workspace-api 0.50.0 or later since it
started while the file predates the binding (workspace-api renders every file
it owns again on its own startup, so that is only until it has run once).

What stays open: a credential file written before 0.50.0 carries no binding,
and every pipeline older than that has one in the repository's history. A
member who may both edit the pipeline in the Console and push to the
repository can move its destination (entering any credentials there, so the
poll vouches for the new one), then push the old file back, and the old
credentials go to the new destination. **Rotate every `filesystem` and
`duckdb` credential saved before workspace-api 0.50.0** and enter the new one
in the Console; that retires the old files, and nothing then distinguishes a
replayed file from a current one. (Such a member can already read the
workspace's own credentials in other ways, which is why the worker does not
pin files to the exact one workspace-api last rendered.)

The shapes on both sides are pinned by workspace-api's fixture
`tests/fixtures/credential_binding/cases.json` (the rendered pipeline file and
the binding, per case), vendored at the workspace-api release tag in `.workspace-api-version` by
`scripts/vendor-workspace-api.sh`; CI re-fetches it and fails on drift, and
`tests/test_credential_binding_fixture.py` reads each file with this worker's
YAML reader and computes its destination.

What this changes for existing pipelines:

- A save in the Console that moves a destination and enters new credentials
  reaches the poll at once and the checkout about a minute later; a run in
  between is refused, and its retry (which re-reads both) runs.
- A duckdb query or attach template changed in the repository, which
  workspace-api already refused to adopt, used to run from the checkout anyway;
  it is now refused until the credentials are entered again in the Console.
- A `filesystem` `file_glob` with a leading `/` is refused. It used to name a
  bucket, not a path inside `bucket_url`, so it never read what it seemed to.
- Roll out workspace-api 0.50.0 before this worker: an older one serves no
  destination, and every `filesystem` or `duckdb` pipeline with credentials
  would be refused.

Source tests take their definition and credentials from one workspace-api
request, not from the repository, and are not checked here.

## The rest_api format

workspace-api owns the format: what a `rest_api` pipeline's `source_config` and
credentials may contain, and why, is in its
[`docs/pipeline-sources.md`](https://github.com/fairtier/workspace-api/blob/master/docs/pipeline-sources.md).
In short: `source_config` is dlt's `RESTAPIConfig`
(`dlt/sources/rest_api/typing.py`) as JSON, so anything dlt documents for
`client`, `resources` and `resource_defaults` works, except what only Python can
say (callables, sessions, `processing_steps`; `null` only in paginator configs, where `"total_path": null` means "no total") and what FairTier decides itself
(`table_format`, `file_format`, `resource_defaults.write_disposition`, merge
strategies other than `upsert` and `insert-only`). A credential is never written
into the config: it is a `{"$secret": "<name>"}` reference, and the secret
fields of every auth type and every header or param named like a credential
must be one: `authorization`, `proxy-authorization` and `cookie` (the whole
name), `*key*`, `*token*`, `*secret*`, `*password*` (anywhere in it), and
`auth` as a name part of its own (`X-Auth`, `x_auth_token`, `authKey`, not
`author`, `authority`, `oauth_callback` or `aUth`). Name parts are split on
`-`, `_`, `.` and where a lowercase ASCII letter meets an uppercase one; a
whole-name match ignores case. A header or param name with a control
character in it is refused.
The format before this one (top-level `base_url`, `auth_method`, `pagination`,
...) is refused with a message that says what to move where; it is not migrated.

What the worker owns:

- **One schema, generated.** [`rest_api_schema.py`](./src/dlt_worker/rest_api_schema.py)
  walks dlt's TypedDicts and `Literal`s from `RESTAPIConfig` and lays FairTier's
  rules over them. The output is committed at
  [`src/dlt_worker/schemas/rest_api_source_config.schema.json`](./src/dlt_worker/schemas/rest_api_source_config.schema.json)
  (JSON Schema draft 2020-12, RE2-compatible patterns) and ships in the image.
  workspace-api vendors it and validates saves with it in Go, so a save and a
  run refuse the same configs.
- **Regenerating it.** After a dlt bump, or a change to the overlay:
  `uv run python -m dlt_worker.rest_api_schema`, commit the file, and move
  workspace-api's `DLT_WORKER_VERSION` pin to that commit or tag.
  `test_the_committed_schema_is_what_the_installed_dlt_generates` fails in CI
  until you do; the generator itself fails when dlt adds a paginator, auth type
  or merge strategy the overlay does not place yet.
- **The shared corpus.** `tests/fixtures/rest_api/{valid,invalid}/*.json`
  (`description`, `write_disposition`, `merge_strategy`, `source_config`, and
  in an invalid case `expect_field`, the field the error must name). Both repos
  run it; every valid case is also built by dlt's `rest_api_source` here and
  each resource extracted against a stubbed API, so a config value that
  crashes dlt is caught. That covers what the corpus covers, not every
  combination dlt might refuse.
- **Checks before a run or a probe** ([`rest_api_config.py`](./src/dlt_worker/rest_api_config.py)):
  the schema; the rules a schema cannot state (a merging resource has a
  `primary_key`, its own or `resource_defaults`'; resource names are unique;
  `resolve` params and `{resources.X.field}` placeholders name a resource;
  `client.base_url` is absolute http(s) with no user or password in it; every
  path dlt will request (a bare-string resource, a resource's name, an
  endpoint's path) stays on `base_url`'s origin if it is absolute, and none
  starts with a placeholder or carries whitespace dlt would strip; an
  endpoint's own OAuth `access_token_url` is on an origin the secrets were
  entered for; the pipeline's `write_disposition` is append, replace or merge
  and its `merge_strategy` upsert or insert-only); every referenced secret has
  a string value; and the secrets are only sent where they were entered for.
  workspace-api stores `origins` (the origins of `client.base_url` and of
  `client.auth.access_token_url`) next to the secrets when they are saved, and
  attaches them to a probe too (for secrets typed into the test, the config's
  own); a config whose origins have moved is refused until the secrets are
  entered again. A failed check is a failed run
  whose message names the field; nothing was built or requested.
- **Write disposition.** The pipeline's `write_disposition` / `merge_strategy`
  is injected as `resource_defaults.write_disposition`, and `pipeline.run()` gets
  none, so a resource's own `write_disposition` wins. The
  [nested-merge guard](#switching-a-pipeline-with-nested-data-to-merge) runs
  when any resource merges, and checks only those resources' tables.
- **Error text** is scrubbed with the secrets, not with `origins`: those are
  addresses, and scrubbing them would hide the base URL from every message.
- **Single-page fallback.** With no paginator set, dlt guesses one and, when it
  cannot, reads one page and only logs a warning. The worker notices this per
  resource ([`paginator_fallback.py`](./src/dlt_worker/paginator_fallback.py))
  and reports it as a run warning: the run still succeeds, and its report
  carries `{"code": "paginator_fallback", "message": "<English text>",
  "params": {"resource": "<name>"}}` to the API (`ReportPipelineRun.warnings`)
  and to the workspace database (`pipeline_runs.warnings`); it is also logged
  and put on the span. Codes are stable snake_case; `message` is what the
  Console shows for a code it does not know. Warnings are bounded as
  workspace-api stores them (a code that is not snake_case drops the
  warning; params become strings; at most 100 warnings, 20 params each,
  messages cut at 2000 characters and param keys and values at 500), the
  same for the API report and the direct database write. They are scrubbed like error
  messages. An API older than the field still takes the report (Connect's
  JSON codec discards unknown fields); a workspace database older than
  workspace-api migration 000011 gets the run row without them (logged once).

Known limit: a paginator that follows next-page URLs from the response
(`json_link`, `header_link`) can be sent to another host, and dlt's client sends
its auth along. That cannot be checked before a run. The same holds for a
`{resources.X.field}` value inside a path, which comes from a response; a path
may not start with one, so the host is always the configured one.

## Merge

From 0.27.0 a `merge` into Iceberg is the worker's own
([`iceberg_merge.py`](./src/dlt_worker/iceberg_merge.py)), not dlt's. dlt reads
the whole load package into memory and commits a copy-on-write upsert per 1,000
rows, each rewriting every data file that holds one of its rows: on a 10M-row
table an initial merge was OOM-killed at the chart's 640Mi, and 100k changed rows
took 80 minutes and wrote 56 GB. The worker's merge works per table chain (a root
table and the nested tables under it) per load package:

1. It reads only the key columns of the package and finds, per data file, the
   positions of the rows the package replaces (without reading the rest of the
   file). If the keys do not fit the memory left in the container, it splits them
   into key ranges and makes one pass per range; each pass reads only the files
   whose key statistics overlap its range.
2. It rewrites each file that has such a row once, into one new file, leaving out
   those rows **and the rows a DuckDB `DELETE`/`UPDATE`/`MERGE` (the SQL editor,
   dbt) removed with position delete files**, then writes the package's rows.
3. It commits once per table, one `overwrite` snapshot that carries
   `dlt-worker.load = <load id>:<table>`. If the table moved in the meantime (a
   DuckDB write, a compaction), nothing is committed, what it wrote is deleted and
   dlt retries the load. A retry skips tables whose marker is already there.

What it does:

- `upsert` replaces every row whose primary key is in the package and adds the
  rest; `insert-only` adds only the rows whose key the table does not have (a row
  deleted from the table does not count). A key twice in one package fails the run.
- **Nested tables** follow dlt's SQL merge: every row of `orders__items` (and
  deeper) whose root is in the package is replaced by the package's own, so a list
  that shrank or became empty loses its old entries. dlt's Iceberg merge kept them.
  The root table commits first, then each nested table, with no transaction
  across them: for a moment a reader can see new parents with old children.
  `insert-only` adds children it does not have and deletes none, as dlt.
- **`hard_delete`** (a column hint, `upsert` only): a root row whose flag is true
  (a `bool` column) or not null (any other type) is deleted with its children and
  not written.
- The first merge into a table that does not exist yet is one append.
- A merge brings `_dlt_load_id`/`_dlt_id` into a table first loaded without them
  as optional columns, as append and replace do.
- It stops, without writing, on a table with equality deletes, with delete files
  PyIceberg would not apply (below), or with metadata it cannot rewrite.

What it costs: the replaced files stay in object storage until the snapshots that
reference them expire and the orphan sweep removes them, which is off unless armed
per machine. On the bench, 100k changes spread over a 10M-row table make
the whole table (~460 MB) unreachable once per merge; 100k recent changes, ~55 MB.
The delete files a merge leaves behind name no live file any more, and
iceberg-maintenance from 0.13.0 compacts such a table; older versions skip it from
then on. A partitioned table, or one written in another format than Parquet, is
written in chunk-sized files rather than one file per rewritten file.

Memory: the merge budgets its key passes from the cgroup's anonymous memory
(`memory.max` minus `anon`, minus 240 MiB for the rewrite and 65 MiB for reading
a file's keys, over 3.5). Outside a cgroup limit it uses `MERGE_KEY_BUDGET_MIB`
(default 64) of keys per pass. Measured numbers are in
[`scripts/pg-merge-bench`](./scripts/pg-merge-bench/README.md) ("The merge"):
100k changes into a 10M-row table in 24 s at a 383 MiB peak, a 65-column table
with ~100 MiB to spare. That 65-column table's *extract*, though, is OOM-killed
at `sql_database`'s default `chunk_size` (50,000 rows) whatever the disposition;
from 0.29.0 the worker sizes the chunks by bytes ([Supported source types](#supported-source-types)).

## Merging into a table somebody deleted rows from

A pipeline with `write_disposition: merge` fails with `UnsafeMergeError`, before
it writes any rows, when the merge could bring deleted rows back. That takes two
things: the table's partitioning was changed (`ALTER TABLE ... SET PARTITIONED
BY`), and rows were then deleted or updated with DuckDB 1.5.x: the SQL editor
before DuckFlight 0.5.0, dbt before this worker's 0.23.0, or an outside DuckDB
1.5 client. DuckDB 1.5 files those deletes where PyIceberg, which does the merge,
does not look for them; DuckDB 2.0 files them correctly but doesn't repair
earlier ones. The same happens if the delete files are of a kind the worker
cannot check.

Rebuild the table, while nothing else writes to it:

```sql
CREATE TABLE ds.t_new AS SELECT * FROM ds.t;  -- or t_new PARTITIONED BY (...) AS
DROP TABLE ds.t;
ALTER TABLE ds.t_new RENAME TO t;
```

Then run the pipeline again. The refused data is still waiting and is loaded
first. Deleting the rows and inserting them again does not help: the old data
files stay in the table, and the next merge would bring back every row in them.

Appends and `replace` are not affected. One run with `replace` also repairs the
table, because it loads the source again from the start. That includes rows you
deleted here but not in the source, and it loses rows the source no longer has.
Don't do it if the source has lists inside rows: the next merge would duplicate
the list entries (see below).
Why and how it is checked:
[`iceberg_merge_guard.py`](./src/dlt_worker/iceberg_merge_guard.py).

## Pipeline names

dlt keeps a pipeline's working directory (`$DLT_STATE_DIR/<name>`), the state it
restores from the destination (incremental cursors included) and, for a source
without a schema of its own (`filesystem`, `google_sheets`), the schema under the
pipeline's name, and it refuses a name with `. % { }` and other characters a file
name can't have (`PV1100`). So the worker does not give dlt the display name
(`name:`) but `dlt_name:` from the file (0.28.0). workspace-api writes it when it
creates a pipeline, `pipeline_<the id as 32 hex digits>`, and never changes it, so
renaming a pipeline keeps its state. A pipeline that existed before keeps the
display name it ran under as its `dlt_name`.

A file without `dlt_name` (written by hand, or by an older workspace-api) runs
under its display name (`display_name:`, or the older `name:`), as before, when
dlt accepts that as a name, and otherwise under `pipeline_<id hex>`. Never change the line of a pipeline that has run: under
another name dlt finds no state, and an incremental pipeline loads everything
again. A `dlt_name` dlt refuses fails the run and says so.

**The name is the path.** A pipeline's name, the stem of
`pipelines/<name>.yaml`, is how the worker finds it: the credential cache is
keyed by it, and the poll serves it beside the uid. `scheduler.json` and the
failure backoff are keyed by the dlt name the file runs under instead
(`dlt/<dlt_name>`, 0.34.0; for a file without the line, its display name when
dlt accepts it, which is the line workspace-api's converge then writes, so the
key stays; the name only when dlt refuses it), because a name can pass to
another pipeline while a run of the old one is still going, and a `dlt_name`
never does (see below). A worker before 0.34.0 kept them by name, or before
that by uid; on every load, before anything is pruned, such an entry is moved
to the file's key (the later stamp when both are there). This needs no API, so
a worker upgraded during an outage reads every pipeline's last run and fires
nothing early.

`id:` (workspace-api's uid) is optional, and workspace-api stops writing it in
release B of workspace as code. When a file has one, it is used to:

- keep `scheduler.json` under the uid as well, which a worker image rolled
  back to one before 0.34.0 finds;
- join the poll: its record is matched through the `id:` first. An older API
  serves only uids; without `id:` the match is by name. A file whose stem is
  not the name the poll serves for its `id:` (or served last, while the API is
  down) is not run (0.40.0): workspace-api never moves a file itself, so that
  is a `git mv` it has not taken, not yet or refused (it refuses every file
  with an `id:` line, and keeps a refused move's pipeline under its old name).
  It runs once the poll serves the new name. A moved file without `id:` waits
  the same way, having no uid until then;
- run one file per uid: a copied file (two files, one `id:`) is not a second
  pipeline. The file at the name the poll serves runs, else the first by path;
- record the run in the workspace database, whose rows keep a uid.

A file without `id:` runs under the uid the poll serves for its name (and,
during an outage, the uid the last poll served), once the join is checked:
the dlt name the file would run under (its `dlt_name` line, else the display
name or `pipeline_<uid hex>` as below, which is also what workspace-api stamps
when it imports such a file) must be the `dlt_name` the poll serves for that
uid (workspace-api 0.58.0 and later; an older one serves none, which is not a
mismatch). It is not, while the checkout lags a delete and re-create under the
same name (a minute or so): the file is the old pipeline's and the uid the new
one's. Then the file is not run and the poll record's run now and last run
are not taken, until the converge writes the new pipeline's file. Until a poll
has named it, workspace-api has not imported the file, so it is not run: the
run could be neither recorded nor reported. A pipeline deleted and created again under the
same name is a new pipeline: its file has a new `dlt_name` (and, from a
release A workspace-api, a new `id:`), which has no `scheduler.json` entry, so
it reads as never run, and it runs under its own
`dlt_name`, so no load state of the old one is restored into it. The credential
cache is keyed by name and checked against the uid it was served for, so a
re-created pipeline is never offered the old one's credentials. The failure
backoff is in memory and keyed like `scheduler.json` (`pipeline/<key>`), so a
late failure of the old pipeline backs off its `dlt_name`, not the new one.

**A run is matched by its uid, never by its name.** A name passes to another
pipeline when one is deleted and another created under it, and that can happen
while the old one's run is still going (or waiting for its retry). So what a run
is joined with goes by the uid it started under (its `id:`, else the one the
poll served for its name when the tick started):

- `ReportPipelineRun` carries that uid and the file's `dlt_name` (`dltName`,
  workspace-api 0.56.0 and later; left out for a file without one), never the
  slug. The API refuses a pair that names two pipelines, and records a run of a
  pipeline deleted while it ran in that pipeline's history.
- A transformation is chained after a pipeline when the pipeline's uid
  (`trigger_after_pipeline_id`) succeeded this tick, not its name: the
  transformation configs are fetched after the pipelines ran, so they can
  already name the new pipeline, which did not run.
- A workflow's pipeline step finds its pipeline, and a run of it this tick to
  reuse, by the step's `ref_id`. A step of a pipeline created since the tick
  read the checkout fails as not found, and runs next tick.
- A retry re-reads the file under the run's name only while it is still the
  same pipeline: the same `id:` when it has one, and the same `dlt_name` (or,
  for a file that had none, the line workspace-api writes for the name it ran
  under). Otherwise the retry keeps the run-start definition.
- A report the API refuses for good (`NotFound`, `InvalidArgument`) is logged
  and not sent again: a run whose `dlt_name` is not its uid's pipeline's ran
  from a file that is not that pipeline's, and stays in the worker's own record.

One case keeps the name: a file with neither `dlt_name` nor `id:` whose
display name dlt refuses is kept under its name. Delete such a pipeline and
create another under the name, and the new one may take the old one's last
run once and wait for its next slot (late, never early); its failure backoff
is lost once when the converge stamps the file's `dlt_name`.

What the name still keys, and why that is safe: the credential cache (checked
against the uid it was served for), and the poll join of a file without `id:`
(checked against the `dlt_name` as above). `scheduler.json` and the failure
backoff no longer do (0.34.0): the old pipeline's run, finishing after a new
one was created under its name, stamps the old `dlt_name`'s entry, which the
next prune drops, so the new pipeline still reads as never run.

Rolling the worker back to 0.33.0: its `scheduler.json` entries are by name
(and by uid for a file with `id:`), so a pipeline without `id:` finds no entry
of its own. With the API reachable it takes the poll's last run (the
one-time seed above) and fires nothing early; during an outage it reads as
never run and fires once. The `dlt/` entries it does not know are pruned, and
its name entries are moved again on the next upgrade.

## Switching a pipeline with nested data to merge

A list inside a row becomes a table of its own (`orders__items`). If append or
replace filled that table, a later merge cannot find its rows, so it would leave
the old list entries next to the new ones. The worker therefore refuses the switch
(`NestedMergeError`) before it reads the source. Nothing is written and no load is
left waiting, so setting the pipeline back to append or replace works at once.

To use merge, create a new pipeline that uses it from the first run and writes to
a new dataset. That reads the whole source again, and rows the source no longer has
stay only in the old tables. Data without lists inside rows can be switched freely.

A pipeline that went from merge to append or replace cannot go back to merge
either, unless a `replace` left its nested tables empty. To tell such rows apart,
append and replace leave `_dlt_root_id` empty in nested tables. Join on
`_dlt_parent_id` instead; it is always filled.

Two cases this does not cover:

- A pipeline that had already gone from merge to append or replace on worker 0.20.1
  or older is not refused, and merging again **does duplicate list entries**. Create
  a new pipeline instead.
- A pipeline that already failed this way on worker 0.20.1 or older has a merge
  waiting, which fails every later run, append and replace included. It needs a new
  pipeline too.

Before 0.28.0 the check itself failed every merge run of a pipeline whose dlt name
is not a Python identifier (`merge-check`, `NYC Taxi Trips`) and that had no schema
yet, a new one or one whose state was lost, with dlt's `InvalidSchemaName`. It
now names the schema it reads with the pipeline name normalized, as a run does.

Why: [`nested_merge_guard.py`](./src/dlt_worker/nested_merge_guard.py).

## Source tests ("Test connection")

The Console can ask "can this thing read my source?" before a pipeline is ever
saved. The probe runs **here**, not in the FairTier API: this is where the
drivers, the baked DuckDB extensions, the box's network path and the
credentials are, and a test that ran anywhere else would be testing a different
thing than the one that runs at 03:00.

So it is a queued job rather than a call. Between config polls the worker
claims its tenant's queued tests (`GetPendingSourceTests`, every
`SOURCE_TEST_POLL_SECONDS`), probes each one in the same subprocess isolation a
run uses, and reports back (`ReportSourceTest`). Claiming happens server-side in
one statement, so two overlapping polls never probe the same source twice.

A probe opens the source, reads **at most one row per table** (10 tables at
most), lands nothing, and reports a line per table — "connected" and "connected,
and the table you named is there" being different answers. `duckdb`,
`sql_database` and `rest_api` have probes; any other type reports that it cannot
be tested here. Every message goes through the same credential scrubber a failed
run does.

A `rest_api` probe runs the same checks as a run, builds the source and reads
**one page per resource** (a child resource reads for the parents on its
parent's first page), outside any dlt pipeline, and reports the rows read per
resource. A test has no pipeline disposition, so only a resource's own merge is
checked for a primary key. The origin check applies as in a run: the probe's
credentials must carry `origins`.

## Transformations (dbt)

Besides ingestion pipelines, the worker runs [dbt](https://www.getdbt.com/) transformations. The control plane provides transformation configs (git repo, ref, schedule); for each due transformation the worker:

1. Shallow-clones the dbt project -- either a connected repo with its own credentials, or the hosted repo from `TRANSFORM_REPO_URL`. A connected `repo_url` must be `https://` (or the hosted repo's own URL, plain `http://` to the in-cluster Gitea); a local path, `file://`, `ssh` or another git transport fails the run. A `dbt_project.yml` or `catalogs.yml` committed as a link to outside the repository fails it too: the worker reads and rewrites both.
2. Prepares the clone (never the repo): merges a `lake` catalog pointing at the box's Lakekeeper into `catalogs.yml` (the repo's other catalogs are kept; its own `lake`, if any, is replaced), sets `flags.use_catalogs_v2` and a project-wide `+catalog_name: lake` when the project doesn't, puts `on-run-start` hooks ahead of the project's own that apply `parquet_can_have_nan` and `DBT_S3_UPLOADER_MAX_FILESIZE` and fail the run if a DuckDB bound did not take, and adds a `duckdb__create_table_as` macro (below)
3. Generates `profiles.yml` (DuckDB bounds + the catalog's OAuth2 client) and runs `dbt deps` if the project declares packages, then `dbt build` — the [dbt-oss](https://github.com/dbt-labs/dbt) 2.x binary, as a subprocess whose environment is an allowlist (no worker credential is reachable from a model's `env_var()`), with telemetry off and the DuckDB driver and extensions baked into the image (nothing is fetched at run time)
4. Reads the per-node outcome from `target/run_results.json` and reports it

**Tables dbt deleted from before DuckDB 1.5.6.** An incremental model with `delete+insert` or `merge` writes Iceberg delete files. The DuckDB 1.5.4 driver in worker images up to 0.20.1 labelled the manifests listing them as `data`, and strict readers refuse the whole table: [iceberg-go](https://github.com/apache/iceberg-go) fails with `manifest file's 'content' metadata indicates "data"`. DuckDB and PyIceberg read it. Newer images label them correctly, but neither a later incremental run nor compaction repairs an existing table; rebuild it by running the model once with `full_refresh: true` in its config, then remove the setting.

**dbt runs on DuckDB 2.0.1** (the ADBC driver, worker 0.23.0 and later; 1.5.x before). DuckDB 1.5.x filed every position delete under the table's current partition spec, so on a table whose partitioning had changed (`ALTER TABLE ... SET PARTITIONED BY`), PyIceberg, iceberg-go and DuckDB 2.0 missed the deletes of rows in files written under an earlier spec ([duckdb-iceberg#1274](https://github.com/duckdb/duckdb-iceberg/issues/1274)). The rows read as live again, and a later PyIceberg delete or upsert wrote them back for every reader. 2.0.1 files them correctly, and 1.5.6 could not delete at all from a table that went from `(g)` to `(g, h)` (`Duplicate field_id`), which 2.0.1 can. Tables an earlier image deleted from are not repaired: run the model once with `full_refresh: true`, or use DuckFlight's `scripts/detect-partition-evolved-deletes.sql` and `repair-partition-evolved-deletes.sql`. What changes for a project's SQL:

- Any error inside a transaction aborts it, parser and binder errors included (in 1.5 those two left it open). A failing model fails as before.
- `SET GLOBAL parquet_can_have_nan = true` runs before the project's own hooks, and the run fails if it doesn't take. Without it, 2.0 trusts Parquet min/max to bound every `DOUBLE`, and files written by pyarrow (dlt, PyIceberg) leave NaN out of min/max and don't count it: `where isnan(x)` or `where x > 100` skipped the NaN rows. DuckFlight sets the same.
- The rest is in DuckDB's [2.0 migration guide](https://duckdb.org/docs/2.0/operations_manual/migration): `~` matches partially, integer `//` and `%` by zero fail, and an untyped `NULL` keeps the `NULL` type.

Tables dbt creates stay Iceberg format v2, which the box's other readers need.

**Row groups, and why the worker adds a macro.** DuckDB 2.0's Iceberg writer, on a table without row-group properties, ends a Parquet row group at 128 MB (Iceberg's default `write.parquet.row-group-size-bytes`) and holds it in memory until then: one per DuckDB thread and per model dbt builds at the same time. No DuckDB setting changes it, and DuckDB's `memory_limit` doesn't make it spill. A run pod's DuckDB gets 192 MB, so on 0.23.0 a staging model over a big table failed with `Out of Memory Error` where 1.5, which wrote DuckDB's 122,880-row row groups, finished. dbt can't set Iceberg table properties, so the worker writes a copy of dbt-oss 2.0.15's `duckdb__create_table_as` into its clone ([`dbt_macros/create_table_as.sql`](./src/dlt_worker/dbt_macros/create_table_as.sql)) that gives every non-temporary table it creates in an Iceberg catalog `write.parquet.row-group-size` (`DBT_ICEBERG_ROW_GROUP_SIZE`, 122880 rows), 1.5's layout. That is DuckDB's property; other writers (PyIceberg, iceberg-maintenance's compaction) ignore it. Later inserts into the table use it too. The copy has to move with `DBT_VERSION`.

- A project that defines `duckdb__create_table_as` itself keeps its own, and its tables get 128 MB row groups; the worker logs a warning. So do projects whose `macro-paths` all point outside the repository, or are empty: the worker never writes the macro outside the clone, and replaces rather than follows a link at its path.
- A row count bounds memory only as far as rows are narrow. A model of about 1 KB a row (122,880 rows is about 120 MB a row group) still ran out of memory at 192 MB next to a second model; setting `write.parquet.row-group-size-bytes` to 16 MiB as well did not bound it in that test (both models then ran out of memory). Such a model needs more memory than a run pod has.
- A table created by an image without the macro (0.23.0) has no such property until it is created again: a `table` model is, every run; an incremental model needs one `full_refresh: true` run if a single run inserts more than its memory holds.

[`scripts/dbt-read-check`](./scripts/dbt-read-check/README.md) checks what a worker image's dbt writes against the box's other readers, and that a staging model over a table many times DuckDB's memory finishes under a run pod's limits. Run it whenever `DUCKDB_DRIVER_VERSION`, `DBT_VERSION` or a reader's version moves.

Transformations run on a cron schedule, on manual trigger, or chained after a successful pipeline run.

### Keeping dbt away from the secrets

A dbt project is code somebody else may have written: its SQL, macros and
packages can read every file and environment variable the dbt process can reach.
In the worker's container those include the age key, the source credentials, the
storage keys and the database password. With `DBT_RUNNER_ADDR` set, dbt runs in a
second container instead:

```bash
DBT_RUNNER_ADDR=127.0.0.1:8090 python -m dlt_worker.dbt_runner
```

Use the same image and the same address in both containers. Give the second one
another user, no volumes but an empty writable `/tmp`, a read-only root file
system, no shared process namespace, and only `LAKEKEEPER_URL`,
`LAKEKEEPER_WAREHOUSE`, the `OIDC_*` client and the `DBT_*` settings. The worker
still clones the repository, with a git token dbt never sees, and sends the
checkout over the connection. Idle, the runner takes about 15 MB; a build's memory
counts against its container and no longer against the worker's.

The runner has to be the container's first process (PID 1), as it is when it is the
container's command. After every run it then kills every other process in the
container and empties the temp dir, so nothing a run starts, not even a process
that left the run's process group, is there to read what the next run gets.
Started any other way, it can only stop the run's process group and says so when
it starts. Its processes are not dumpable, so a run can't read their memory or
attach to them, and a connection that waited during a run is turned away, so a
run can't leave a request of its own for the next token. Before a project's own
hooks, a run turns DuckDB's community extensions off, which can't be undone while
the database runs: a project can't load native code from there.

What changes for a project: it can't use files outside its repository, and a link
that points out of the repository fails the run.

What this does not protect: the OAuth client in `profiles.yml`. dbt needs it to
reach the catalog, so a project can read it and do whatever that client may do.
Give dbt a client that can only use the catalog, or a token as described next.

Nor does it limit dbt's network. Two containers of one pod share one network
namespace, so a NetworkPolicy can't tell them apart: dbt reaches whatever the
worker reaches, the catalog, every service of the cluster that admits the pod, and
the internet, and it can send there whatever it can read, its catalog access
included. A pod of its own per run lets dbt's network be limited: see
[A pod per run](#a-pod-per-run).

#### A token for dbt

`DBT_CATALOG_TOKEN_FILE` gives dbt an identity of its own: a Kubernetes service
account token that only Lakekeeper accepts. It needs a worker newer than 0.20.2.
[workspace-gitops](https://github.com/fairtier/workspace-gitops/blob/master/ARCHITECTURE.md#dbts-access-to-the-catalog)
has all of this behind one switch. By hand:

1. Lakekeeper: set `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION=true` and
   `LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE` to an audience of the catalog's
   own, such as `lakekeeper.<namespace>.svc`. Not Lakekeeper's default,
   `https://kubernetes.default.svc`: on many clusters the Kubernetes API accepts
   that audience too, so the token would work there as well. Lakekeeper's service
   account needs the cluster role `system:auth-delegator` to check tokens.
2. Pod: give it a service account without any rights and
   `automountServiceAccountToken: false`. Mount a projected `serviceAccountToken`
   with that audience and `expirationSeconds: 43200` in the dbt container only,
   point `DBT_CATALOG_TOKEN_FILE` at it, and leave out the `OIDC_*` variables there.
3. Grant: Lakekeeper knows the account as `kubernetes~<UID>`. Run a transformation
   once first: the refused attempt makes the account known to Lakekeeper. Then, as an
   administrator of the catalog, with the warehouse's id from
   `GET /management/v1/warehouse`, give it `describe` and `select` on the
   warehouse, and make it a member (`assignee`) of the role `transformations`:

   ```bash
   user="kubernetes~$(kubectl get serviceaccount <name> -o jsonpath='{.metadata.uid}')"
   curl -f -H @auth-header -H 'Content-Type: application/json' \
     "$LAKEKEEPER_URL/management/v1/permissions/warehouse/<id>/assignments" \
     -d "{\"writes\": [{\"type\":\"describe\",\"user\":\"$user\"},{\"type\":\"select\",\"user\":\"$user\"}]}"
   curl -f -H @auth-header -H 'Content-Type: application/json' \
     "$LAKEKEEPER_URL/management/v1/permissions/role/<role id>/assignments" \
     -d "{\"writes\": [{\"type\":\"assignee\",\"user\":\"$user\"}]}"
   ```

   `auth-header` is a file with the line `Authorization: Bearer <administrator's token>`.
   A 409 means that one of them exists already and none was written. The role's
   id is in `GET /management/v1/role`.

   dbt writes only to the schemas the transformations list: workspace-api creates
   them and gives the role `create` and `modify` on each (its
   `docs/transformation-schemas.md`). Not `create` on the warehouse: dbt could then
   make any namespace, one a pipeline loads into later included. Not `modify` on
   the warehouse either: in Lakekeeper that also deletes the warehouse, changes its
   storage and its storage credential, and reaches every namespace and table in
   it, the pipelines' tables included. A run that writes elsewhere fails, and its
   reason names the schema and the setting.
   Never give it a namespace that a pipeline writes to.

   A recreated account has a new UID and so is a new user to Lakekeeper: it needs
   the grants again, and the `ownership` of what the earlier one created. Then delete
   the earlier user (`DELETE /management/v1/user/<id>`), which takes its grants with it.
4. Check: run any transformation. The log says "This run has access to the catalog
   until ...". Without the grant the run fails before dbt starts and says so.

There is no fallback. If the token is missing, or the warehouse isn't granted to
it, the run fails before dbt starts and says which. A project can still read the
token and use it, from anywhere that reaches the catalog, until it expires or its
pod is deleted: the token is bound to the pod. To revoke it at once, delete the pod.
To revoke the account for good, delete the service account; every token of it then
stops working.

DuckDB keeps the token a run started with, so the token has to outlast the longest
run. Kubernetes replaces it after 80% of its life: with 12 hours, a run has at
least 2 h 20 min, against the default limit of 2 hours
(`TRANSFORMATION_RUN_TIMEOUT_SECONDS`). A run that the catalog refuses
because it took longer fails and reports when its access ended.

### A pod per run

With `DBT_RUN_MODE=pod` the worker creates a Kubernetes Job for every dbt run, in
a namespace of its own (`DBT_RUN_NAMESPACE`, default `fairtier-transform`). The pod
runs `python -m dlt_worker.dbt_runner --once` from the worker's image and gets the
same protocol as the dbt container above, but the pod is its own: NetworkPolicies
that select it alone, its own memory limit, and a catalog token that ends with it.
[workspace-gitops](https://github.com/fairtier/workspace-gitops/blob/master/ARCHITECTURE.md#dbt-run-pods)
sets all of this up behind `dbtRun.mode`.

One run goes like this:

1. The run child clones the project and creates Job `dbt-run-<random>` with
   `backoffLimit: 0`, a deadline of the run timeout plus 5 minutes, and
   `ttlSecondsAfterFinished: 30` (not 0: the worker reads why a pod ended from its
   status, and with 0 Kubernetes may delete it first). The pod passes Pod Security `restricted`, mounts nothing but an
   empty `/tmp` and a token for `DBT_RUN_TOKEN_AUDIENCE` that lasts the run timeout
   plus 15 minutes, and gets a random value, `DBT_RUN_NONCE`.
2. The runner first connects to `DBT_RUN_NETWORK_CHECK` (`host:port`, comma
   separated), a service its NetworkPolicies must keep it away from, and to the
   kubelet on its own node (port 10250, from `status.hostIP`), until both are
   refused. The kubelet is up whenever the pod runs, so the check can't pass
   because the other target happens to be down. For the first moments of a pod the rules may not be in place yet (on k3s
   up to 70 ms, measured). If the target still answers after 30 seconds, the run fails
   with "the network rules are not in force". `off` skips the check, for a cluster
   without NetworkPolicy where that is accepted; it has to be said explicitly.
3. Only then does it listen on port 8090. The first connection that sends the value
   gets the run, every other one is closed unread. The value is out of the
   environment before dbt starts.
4. The worker waits for the pod's address, connects and sends the value, then the
   checkout. After the one run the runner exits.
5. The worker's parent process deletes the Job however the run ended, including a
   run stopped at its deadline, and tries again if the API fails. Before every run,
   and when it starts, the worker deletes every Job labelled `app=dbt-run`: runs are
   one after another, so any such Job is a leftover. Kubernetes refuses the token about 10 seconds
   after the pod is gone, and accepts it until then, also from a finished pod.

A run that fails because of its pod says why, from the pod's status: out of memory
(the limit), evicted, the deadline, an image that can't be pulled, the network check,
or no pod at all (the namespace's quota or Pod Security refused it).

The worker's ServiceAccount needs, in the run namespace only: `jobs` create, get,
list, watch, delete, and `pods` get, list, watch. It finds the API from
`KUBERNETES_SERVICE_HOST` and its token, CA and namespace at the usual
`/var/run/secrets/kubernetes.io/serviceaccount`. No `kubernetes` package: a few
REST calls with `urllib`.

| Variable                  | Default               | Description |
| ------------------------- | --------------------- | ----------- |
| `DBT_RUN_NAMESPACE`       | `fairtier-transform`  | Where the Jobs go |
| `DBT_RUN_IMAGE`           | _(required)_          | The run pod's image: the worker's own |
| `DBT_RUN_SERVICE_ACCOUNT` | `dbt-run`             | The run pod's account; it needs no rights in Kubernetes |
| `DBT_RUN_TOKEN_AUDIENCE`  | _(required)_          | Audience of the run pod's catalog token (see [A token for dbt](#a-token-for-dbt)) |
| `DBT_RUN_LAKEKEEPER_URL`  | _(required)_          | The catalog as reached from the run namespace |
| `DBT_RUN_MEMORY_LIMIT`    | _(required)_          | The run pod's memory limit. Set `DBT_DUCKDB_MEMORY_LIMIT` to fit it |
| `DBT_RUN_MEMORY_REQUEST`  | `32Mi`                | Small on purpose: under memory pressure a run pod is the first to go |
| `DBT_RUN_CPU_REQUEST` / `DBT_RUN_CPU_LIMIT` | `10m` / `1` | |
| `DBT_RUN_TMP_SIZE`        | `6Gi`                 | `/tmp` of the run pod: checkout, packages, DuckDB's spill |
| `DBT_RUN_STORAGE_REQUEST` / `DBT_RUN_STORAGE_LIMIT` | `64Mi` / `7Gi` | The run pod's ephemeral storage: `/tmp`, logs and the writable layer |
| `DBT_RUN_NETWORK_CHECK`   | _(required)_          | `host:port[,host:port]` the run pod must not reach, or `off` |
| `DBT_RUN_START_SECONDS`   | `300`                 | How long a run pod may take to start |

The worker refuses to start in pod mode when a required one is missing, or when
`TRANSFORMATION_RUN_TIMEOUT_SECONDS` is 0: the token has to end.

### Checking that dbt can't read the worker's secrets

From 0.30.0, in the worker container of a running worker:

```bash
kubectl -n fairtier-system exec dlt-worker-0 -c dlt-worker -- python -m dlt_worker.probes dbt-isolation
```

It builds a dbt project of its own exactly where this worker builds
transformations (a run pod in pod mode, the dbt container with `DBT_RUNNER_ADDR`)
and asks from inside that build whether it can read the age key, the pipeline
files, the dlt state, the worker's Kubernetes token, the `dlt-oidc` client (in
dbt's environment or as the catalog client in its profile), the runner's own
environment, and the storage key, git token and database password of the worker's
environment. Each check is a singular test with `severity: warn` that returns a row
only if the build read the thing's content, so only a test status comes back, and
the probe prints nothing else: no content, no dbt output, no test messages. Three
controls have to read (a file every container has, `PATH`, the run's own profile),
or there is no answer. The `worker` column says whether the worker container has the
thing at all.

| Exit | Last line |
| ---- | --------- |
| 0 | `RESULT: isolated: ...` |
| 1 | `RESULT: not isolated: ...`, naming what the build read; also when dbt runs in the worker's own container |
| 2 | `no valid answer ...`: the run failed, a control didn't read, or a check didn't answer |

What the checks had to learn: dbt-oss v2 reports a test whose query errors and
one that returns rows both as `fail` with the same message, so the tests warn
instead of failing. `count(*)` over a file doesn't open it, so a check needs
content (`octet_length(content) > 0`). And `read_text` fails on the first file
that isn't UTF-8, such as `.git/index` in the checkouts, so the checks use
`read_blob`. An error on a single file is a refused read (`not readable`); on a
directory it says nothing about the other files there, so it is `no answer`.

In pod mode the probe makes one run Job like a transformation does and deletes it
afterwards, also when the `kubectl exec` session drops. The worker deletes every
run Job before it starts a transformation, so a transformation starting meanwhile
ends the probe's run: that gives exit 2, and running it again is enough. The dbt
container takes one run at a time, so there a transformation starting during the
probe waits for it and fails after a minute: run it when none is due.

### Checking that new pods can't reach the metadata address

From 0.39.0, in the worker container of a worker in pod mode:

```bash
kubectl -n fairtier-system exec dlt-worker-0 -c dlt-worker -- python -m dlt_worker.probes metadata-address --pods 24
```

It starts N new pods (default 24, at most 200) one after another in
`DBT_RUN_NAMESPACE`, under the run pods' NetworkPolicies, with the worker's image,
no token, no volume and no environment. The first thing each does is connect to
`169.254.169.254:80` (bash's `/dev/tcp` under `timeout 3`, a millisecond or two
after the container starts; Python starts too slowly to hit the first moment
reliably). Its exit code is the whole answer: `REACHED`, `refused` (the
NetworkPolicy's answer) or `no answer` (a drop, or nothing listening). The probe
deletes each pod's Job before it starts the next.

This is the first moment of a pod, before its NetworkPolicy rules exist: on k3s
most such first connections get through. What closes it is a rule at the node
(workspace-gitops `charts/metadata-block`), which drops them, so with it every pod
says `no answer`.

| Exit | Last line |
| ---- | --------- |
| 0 | `RESULT: not reachable: none of N new pods reached 169.254.169.254` |
| 1 | `RESULT: REACHABLE: k of N new pods reached ...` |
| 2 | `no valid answer ...`: not pod mode, or a pod didn't start or didn't say (it names which) |

The run namespace's quota allows two pods, one of them for a run pod that is
still terminating; the probe takes that one, so run it when no transformation is
due. The worker deletes only its own run Jobs (`app=dbt-run`); the
probe's are `app=metadata-probe`, and their deadline and TTL end any it leaves.

### When the catalog restarts during a run

DuckDB repeats a failed request for about half a second. If that isn't enough, the
run fails, and its report says that the catalog could not be reached. The worker
doesn't run the model again by itself: a commit can be saved and only its answer
lost, and then a second try at an incremental model without a `unique_key` adds the
same rows twice. Check such a table before running the transformation again; other
models can simply be run again.

## Workflows

A workflow (workspace-api `workflow.v1.WorkflowService`) is a named, **linear** list of steps, each an existing pipeline or transformation, with one optional cron schedule. The worker fetches them every tick with `GetWorkflowConfigs` and runs the due ones; a workspace-api that predates workflows answers 404/Unimplemented, which the worker treats as "no workflows" (logged once).

- **Due:** a manual trigger (`trigger_now`) is due even when the workflow is disabled; otherwise a disabled or schedule-less workflow is not; otherwise its cron is evaluated from the server's `last_run_at` (the start of the last run *whatever its outcome*, so a failing workflow waits for its next slot); never run means due. The server stores only five-field cron for workflows (`@daily`-style macros are refused at save time); the worker holds the schedule to the same rule anyway (see "A schedule is held to workspace-api's cron rule").
- **One run, one id:** the pending run's id for a manual run, otherwise a fresh UUID, used for every report. The first report (`running`, every step `pending`) is what clears the trigger server-side.
- **Steps run exactly like standalone runs** — same subprocess isolation, pipeline retries, local-first rows and `ReportPipelineRun` / `ReportTransformationRun`; the step records the id of the run it produced, and reports it already with the step's `running` report (sent once that run has its id and local row, before it executes), so a worker killed mid-step leaves the step linked to its run. A step that fails or reuses a run without running anything skips the `running` report and goes straight to its outcome. Pipelines are looked up in the checkout (definitions) by the step's uid, never its name (see [Pipeline names](#pipeline-names)), with credentials resolved as for a scheduled run; transformations among the tick's `GetTransformationConfigs`. A target that is missing, disabled or has no usable credentials fails its step without running. "Disabled" is the definition file's `enabled` for a pipeline — it wins over the server's database-derived `ref_enabled`, which can lag the checkout — and `ref_enabled` for a transformation.
- **One run at a time:** the server leaves a workflow whose latest run is still `running` out of `GetWorkflowConfigs` (until that run is reported finished, the worker fails it as an orphan at its next start, or the API's stuck-run sweep fails it), so the worker never starts a second run beside one. Workflow and step timestamps are the run's own (see "Run start vs. schedule baseline" above).
- **A failed step stops the run** unless its `on_failure` is `continue`: on `stop` (the default, and what a server that predates the field means) the remaining steps are `skipped`; on `continue` they run anyway. Either way a run in which any step failed ends `failed`, its error naming the first failed step and how many failed after it. The workflow run is re-reported (all steps) after every transition; a report that fails is not retried in place — the next transition carries everything. An undelivered *final* report is kept on the worker's volume and retried at the start of later ticks until it lands (see "Undelivered final reports" above), holding that workflow back for up to 10 attempts — but only when the failure is transient. A manual run cannot run twice either way: its served id is checked against the outbox and the database before the workflow runs (see the local-first section above). A report the API refuses for good (`InvalidArgument`: malformed; `NotFound`: the workflow was deleted or the run id is another workflow's) fails the same way every time, so it is dropped at once with an error log and a `workflow.report_dropped` event. `Unauthenticated` / `PermissionDenied` count as transient: an operator fix can land within the retry window.
- **Retries:** a step with `retries` (0–5) runs its target again after a failed attempt, waiting `retry_delay_seconds` before the first retry and twice as long before each further one (60 with 3 retries: 60, 120, 240 s), a second at a time, so a cancel or a shutdown cuts the wait short (a shutdown leaves the step failed). Each attempt is a run of its own under a fresh run id (a pipeline's definition and credentials re-read first, as for its own retries, so a fix saved meanwhile is what the retry runs; a transformation clones its repository afresh anyway); the step is reported `running` again with that run and its `attempt`, and keeps the first attempt's `started_at`. Every step report carries `attempt` (1 from the step's start, 0 for a step not started) and `max_attempts`, the step's `retries` + 1 in the config this run uses (workspace-api 0.94.0 keeps the first it gets as the run's own, so the Console's "attempt 2 of 3" is not read from a definition edited since; an older API ignores it); a retry that ends up running nothing (the target disabled meanwhile) leaves the step on the attempt that ran, linked to that attempt's run. A step that fails without running anything (target disabled, missing, no credentials) is not retried: the same check would fail the same way. A run the step took over from earlier in the tick (see below) is attempt 1, and a retry then runs the target afresh — for a transformation never under its queued Run-now's id, which attempt 1 used. A pipeline's own retries (`PIPELINE_MAX_RETRIES`) happen inside every attempt.

### Cancelling a run

A person cancels a running workflow run in workspace-api (`CancelWorkflowRun`); the worker learns of it from the answer to any `ReportWorkflowRun` (`cancelRequested`), and stops:

- **Between steps:** the answers to the start report and to every step's end report. A run cancelled while the worker picked it up (the very first report answers so) runs no step at all.
- **Mid-step:** while a step runs, and while it waits to retry, a background thread sends the run's current report again every `WORKFLOW_CANCEL_POLL_SECONDS` (the copy the main thread last sent, so the server takes nothing it did not have; one lock serialises the two threads' workflow reports, and the thread has an HTTP session and token of its own; its sends are spans of the step's trace). On a cancel it sets the event the step's run is watching: the run's whole process group is stopped as at the deadline (SIGTERM, SIGKILL after 30 s), and with `DBT_RUN_MODE=pod` the run's Job is deleted, as after every dbt run, which is what stops dbt in its pod. A run not started yet is not started. With `PIPELINE_SUBPROCESS=0` a pipeline runs in the worker's own process and cannot be stopped midway: a cancel then takes effect once the step has ended. A cancel learnt from the last step's end report has nothing left to stop, and the run ends as it ended. The API also answers `cancelRequested` to a report it drops as late (the run already finished, e.g. failed by its stuck-run sweep), and the worker stops just the same: its run ends `cancelled` as above, while the API keeps the outcome it had.

The stopped run is recorded local-first and reported to the API with status `cancelled` (the run tables have no status CHECK, and the API announces nothing for it), and is never retried, by the pipeline's own retries or the step's: a failure of an attempt once the cancel is set ends the run `cancelled` too, the failure kept in its message. A cancelled run is no failure: it moves neither the failure backoff nor the schedule baseline, chains nothing, and another workflow's step in the same tick, or the target's own due run later in the tick, runs that target afresh rather than taking it over. A transformation Run-now taken over by a workflow step (attempt 1 runs under its id) shares the step's fate: a cancel of the workflow ends that Run-now `cancelled` too, and it is not run again under the same id. The step that was running ends `cancelled` (`completed_at` set), every later one `skipped`, and the run `cancelled`, with an error saying where it stopped ("cancelled while step 2 (pipeline 'orders') ran", "cancelled before step 3 (transformation 'marts') ran"). `cancelled` is finished wherever finished counts: the served-run-id check, the finished-run reads, the start guard, the outbox.

**Order within a tick and double runs.** A tick runs pipelines, then workflows, then transformations, and nothing runs twice in it:

- A step whose pipeline already ran this tick by its own schedule or trigger (or whose target an earlier workflow ran) takes that run's outcome instead of running again — a failure included; that run already exhausted its retries.
- A transformation a step ran is not run again by its own schedule, chain or trigger in the same tick. If it had a manual trigger pending, the step's run *is* that run (reported under the pending id).
- A pipeline a step ran moves its own `scheduler.json` baseline on success (and its failure backoff on failure) exactly like a standalone run — to the tick's time, not the step's start, so its own cron neither fires again right after nor drifts later; a transformation's baseline is server-side and moves with the reported run.
- A pipeline a step ran successfully still triggers its `trigger_after_pipeline` transformations later in the same tick — unless that transformation was itself a step, which already ran it.

The intended setup is still to clear the step targets' own schedules: across ticks a target with its own cron can run both on its own and inside the workflow.

**Crash safety.** Workflow runs are reported to the API only; there is no local-first workflow row. When `WORKSPACE_DB_URL` is the workspace-api's own database (the workflow tables exist there), the worker ends, at startup, every workflow run still `running` — a worker that has just started has none in flight, and by the single-worker invariant above neither has anyone else — by sending its final report through `ReportWorkflowRun`: the step that was running `failed` (keeping its pipeline/transformation run id), the ones that never ran `skipped`, finished ones as they were. The interrupted step's own pipeline/transformation run was failed (and reported) just before, with every other orphaned run (see the local-first section above), so the step and its run agree — and the notifications are exactly those of a step that failed any other way: that run's own "failed", plus the one for the workflow. Going through the API, not SQL, is what raises the one "workflow failed" notification; a report that does not land is kept and retried on the next ticks like any undelivered final report, and a workflow run whose real final report the outbox holds is not failed as an orphan. A run a cancel was asked for (`workflow_runs.cancel_requested_at`) is ended `cancelled` instead — the interrupted step `cancelled`, the rest as above — and the startup claim ends that step's own pipeline or transformation run `cancelled` too, so neither raises a failure notification: stopped is what was asked for. Which runs are being cancelled is read once, before both claims (`WorkspaceRecorder.workflow_cancels`), and both act on that reading: a cancel that lands while they run leaves the workflow run, its step and the step's run all `failed`, never a `cancelled` step whose run reads `failed` (the API announces no workflow run that was being cancelled; the step's own run is announced as any failed run). A database before that column (workspace-api's migration 000031) has no cancel, and the step's `attempt` reads as 0 there. A pipeline or transformation run with a `cancel_requested_at` of its own (workspace-api's migration 000033: the API's stuck-run sweep ended an unheeded workflow cancel and left the step's run `running` with the request, so it stays that pipeline's active run) ends `cancelled` too, unannounced, when the startup claim or the periodic stale-run sweep finds it orphaned (the request is read in their own UPDATE); a database before that column has no such request. The periodic stale-run sweep does not touch workflow tables. Everything else — no workspace database, a standalone store without those tables, a report that never lands — is left to the API's own stuck-run sweep, which judges a run by its steps and notifies too.

## Observability

Besides `/healthz` and structured logs, the worker emits OpenTelemetry traces and metrics over OTLP/HTTP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. With it unset nothing is exported and no SDK is installed — the instrumentation compiles down to no-op API calls, so leaving telemetry off costs nothing.

**Traces.** One trace per poll tick. `dlt_worker.poll` is the root; under it sit the control plane RPCs (`pipeline.v1.PipelineService/GetPipelineConfigs`, …), one `dlt_worker.pipeline.run` per due pipeline (with a `dlt_worker.pipeline.attempt` child per retry), and one `dlt_worker.transformation.run` per due transformation (with `dlt_worker.git.clone`, `dlt_worker.dbt.deps`, `dlt_worker.dbt.build` children), and one `dlt_worker.workflow.run` per due workflow with a `dlt_worker.workflow.step` per step, under which the step's own pipeline or transformation run span sits with trigger `workflow`. Pipeline runs execute in a subprocess, and the trace context is propagated into it, so `dlt_worker.pipeline.execute`, `dlt_worker.source.build`, `dlt_worker.dlt.run` and one `dlt_worker.iceberg.load` per destination table join the same trace. Events mark the things that are worth seeing inside a run but do not deserve a span of their own: `pipeline.retry`, `pipeline.config_refreshed` (a retry's re-read found a newer definition or credentials — the changed field *names*, never values), `run.timeout`, `run.subprocess_died` (with the exit code — an OOM kill leaves nothing else behind), `pipeline.resumed_pending` (see below), `pipeline.skipped`, `central.unreachable`, `iceberg.credentials_refreshed`, `workflow.step_reused_run` (a step took a run its target already made this tick), `workflow.step_retry` (a step's failed attempt is run again, with its delay), `workflow.cancelled` (where a cancel stopped the run), `run.cancelled` (a run's process group stopped by a cancel), `pipeline.cancelled` (a run cancelled after a failed attempt), `run.already_finished` (a served Run-now id that had already finished here was not run again; its report was sent again — see the local-first section), `run.finished_check_failed` (the workspace database could not say whether it had, so it waits a tick), `run.already_started` (a served id whose row was left running: the sweep's to fail), `run.finished_meanwhile` (its row finished between the check and the start write; nothing ran), `run.given_up` (a served id whose wait ran out was reported failed once, never run), `workflow.report_failed`, `workflow.report_dropped`.

**Resumed runs.** A run that dies after extract or normalize (an OOM kill, the deadline kill) leaves a pending load package in the dlt state. dlt's `run()` then only finishes that package on the next run and returns without extracting the data it was given. The worker detects this (the dlt trace has no `extract` step), logs it, adds `pipeline.resumed_pending` to the span and calls `run()` once more in the same run, so the run delivers its own data as well as the earlier one's. A second `dlt_worker.dlt.run` span, marked `dlt_worker.run.after_resume`, covers that call. `rows_loaded` is the sum of both. An incremental cursor was already advanced by the earlier extract, so the second call extracts only what is new. If the second call fails, the run fails, but the resumed package stays loaded and counted, and the error message says so. The worker never makes more than one extra call.

**Metrics.** `dlt_worker.pipeline.runs` / `.run.duration` / `.rows_loaded` / `.attempts`, `dlt_worker.transformation.runs` / `.run.duration` / `.nodes`, `dlt_worker.workflow.runs` / `.run.duration`, `dlt_worker.poll.duration`, `dlt_worker.api.requests` / `.request.duration`, `dlt_worker.workspace_db.operations`, `dlt_worker.iceberg.rows_appended` / `.append.duration` / `.credential_refreshes`, and `dlt_worker.process.memory.rss` (the number that decides whether the next run gets OOM-killed). Attributes are deliberately low-cardinality: pipeline/transformation/workflow name, source type, status, trigger kind — never run ids or error messages, which live on spans.

**Secrets.** Source credentials, connection strings and git tokens reach exception text routinely, so spans never record raw exceptions on any path that touches them: what reaches a span is the same scrubbed message that goes into the run report, or the exception type alone.

## Development

Requires [uv](https://github.com/astral-sh/uv); it runs the Python in `.python-version`, the one the image ships.

```bash
# Install dependencies
uv sync

# Run tests (the `db` ones are skipped without a database)
uv run pytest tests/ -v

# DB tests: the worker's SQL against workspace-api's real schema
docker run -d --name dlt-worker-pg -e POSTGRES_PASSWORD=test -e POSTGRES_DB=workspace -p 5432:5432 postgres:17
scripts/apply-workspace-api-migrations.sh postgresql://postgres:test@localhost:5432/workspace
TEST_DATABASE_URL=postgresql://postgres:test@localhost:5432/workspace uv run pytest -v -m db

# Type check (using ty from Astral)
uv run ty check

# Run locally
uv run python -m dlt_worker
```

**The workspace-api pin.** `.workspace-api-version` names one workspace-api release, and three things follow it: the vendored credential-binding fixture and pipeline schema (`scripts/vendor-workspace-api.sh`), and the database schema the `db` tests run against (`scripts/apply-workspace-api-migrations.sh`, which applies that release's `postgres/migrations/*.up.sql` in order). CI's Lint job fails on vendoring drift, and its DB job builds the schema from the pin. To bump it, write the new tag, run `scripts/vendor-workspace-api.sh`, commit what changed, and run the DB tests against a fresh database. Move it with the workspace-api the boxes run (`charts/workspace-api` in workspace-gitops), so the DB tests check the schema the worker meets there; a database a migration behind is covered by the tests that drop the column it adds.

## License

Apache-2.0 -- see [LICENSE](LICENSE).
