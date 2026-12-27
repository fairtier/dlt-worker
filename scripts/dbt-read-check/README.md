# dbt read check

Checks that the tables a worker image's dbt writes read the same in every
other reader on a workspace. Run it whenever the image's dbt or DuckDB driver
(`Dockerfile`: `DBT_VERSION`, `DUCKDB_DRIVER_VERSION`) or a reader's version
moves.

```bash
docker build -t dlt-worker:local .
scripts/dbt-read-check/run.sh dlt-worker:local
```

It needs Docker and network access. It starts a local Lakekeeper with an
object store that vends credentials (`compose.yml`), and removes both,
volumes included, when it ends; the uv cache volume `dbt-read-check-uv` is
kept. It prints `PASSED` and exits 0 only if every reader returns what the
source says each model holds.

## What it does

1. Writes `raw.src` (DuckDB 2.0.1) and `raw.floats` (PyIceberg).
2. Runs `dbt build` four times through the image's own `build_project`, on
   `project/`: two incremental models, one `delete+insert` and one `merge`,
   and `nan_filter`. Before the 2nd and 3rd run the models' partitioning
   changes, from none to `(g)` to `(g, h)`. Before the 4th, the source changes
   a row in every file of all three specs, so dbt deletes from all of them.
3. Reads every model with DuckDB 2.0.1 (the engine inside DuckFlight),
   DuckDB 1.5.5 (the engine inside the box's Rill), PyIceberg 0.12.0 (what
   iceberg-maintenance and dlt's merges read with), and DuckFlight itself
   over Flight SQL. PyIceberg also checks that the tables are format v2.
4. Deletes one row with PyIceberg and reads again. This is the failure that
   matters: when PyIceberg misses some of dbt's deletes, its rewrite brings
   the deleted rows back, for every reader.
5. Runs iceberg-maintenance with `MIN_DELETE_FILES=1`, so every model with
   a delete file is due, and reads again. Maintenance (0.15.0 and later)
   applies dbt's deletes in its rewrite and drops the delete files; `run.sh`
   fails unless both models log `compacted ..., applying and dropping`. Then
   `readers.py compacted` checks the swap: each model's head is a `replace`
   snapshot marked as maintenance's whose parent is the head from before
   maintenance ran (so the swap is one snapshot), its manifests hold no delete
   file, its parent holds the same rows, and no snapshot of the table holds
   none.

6. Memory: writes `raw.yellow_trips` like dlt does (PyIceberg appends of
   pyarrow batches, NYC-taxi columns, 20M rows by default, about 1 GB as
   Parquet), then builds `project-memory/` in a container with a run pod's
   bounds: memory 576Mi, DuckDB 192MB, 2 DuckDB threads, one CPU. It holds the
   demo's `stg_trips` staging model and a second big model, which dbt builds
   at the same time. It prints the container's `memory.peak`, then checks that
   both tables carry the worker's `write.parquet.row-group-size`, so a run
   that fit for another reason still fails. `MEMORY_ROWS`,
   `POD_MEMORY`, `DUCKDB_MEMORY` and `DUCKDB_THREADS` change those;
   `MEMORY_ROWS=0` skips the stage. `DBT_ICEBERG_ROW_GROUP_SIZE` reaches the
   build as set (empty reproduces 0.23.0).

`nan_filter` counts NaN rows with filters that DuckDB pushes into the Parquet
scan. Without `parquet_can_have_nan` (DuckDB 2.0) the counts are 0.

The readers' versions are settings: `RILL_DUCKDB`, `DUCKFLIGHT_DUCKDB`,
`PYICEBERG`, `DUCKFLIGHT_VERSION`, `MAINTENANCE` (an image, so a local
build of iceberg-maintenance can stand in for a release). `FIRST_SPEC` and
`SECOND_SPEC` set the partitioning before the 2nd and 3rd run; an empty value
skips that change.

## Results when the driver moved to DuckDB 2.0.1 (worker 0.23.0)

| Image | Partitioning | dbt | DuckDB 1.5.5 | DuckDB 2.0.1, DuckFlight, PyIceberg | After a PyIceberg delete |
|---|---|---|---|---|---|
| 0.22.1 (driver 1.5.6) | none, `(g)`, `(g, h)` | the deleting run fails: `Duplicate field_id 1000` | | | |
| 0.22.1 (driver 1.5.6) | none, `(g)` | succeeds | correct | 942 rows instead of 900: 42 deleted rows are back | 42 rows back in every reader, DuckDB 1.5.5 included |
| 0.23.0 (driver 2.0.1) | both | succeeds | correct | correct | correct |

On 0.23.0 without the `parquet_can_have_nan` hook, `nan_filter` held 0 and 0
instead of 2 and 2.

## Results when the Iceberg row groups were bounded (worker 0.23.1)

The memory stage, 20M rows, pod 576Mi, DuckDB 192MB, 2 threads:

| Image | stg_trips and trips_by_zone | memory.peak |
|---|---|---|
| 0.22.1 (DuckDB 1.5.6), stg_trips alone | succeeds | 397 MiB |
| 0.23.0 (DuckDB 2.0.1) | both fail: `Out of Memory Error ... (179.6 MiB/183.1 MiB used)` | 576 MiB |
| 0.23.1 (DuckDB 2.0.1, row-group-size 122880) | both succeed, both tables carry the property | 301–325 MiB (two runs) |

## Results when maintenance began compacting dbt's deletes (iceberg-maintenance 0.15.1)

`MEMORY_ROWS=0`, the other settings at their defaults; the four readers are
DuckDB 2.0.1, DuckDB 1.5.5, PyIceberg 0.12.0 and DuckFlight 0.5.1.

| Image | Maintenance | Compaction of both models | Four readers, after | The swap |
|---|---|---|---|---|
| 0.42.0 | 0.15.1 | 40 files into 24, 17 delete files applied and dropped | agree, 899 rows | one `replace`, parent holds the same rows, no empty snapshot |
| 0.43.0 | 0.15.1 | 40 files into 24, 17 delete files applied and dropped | agree, 899 rows | one `replace`, parent holds the same rows, no empty snapshot |
| 0.43.0 | 0.15.0 (control) | 40 files into 24, 17 delete files applied and dropped | agree, 899 rows | an `append` on top of a `delete` snapshot with no rows: FAILED |
