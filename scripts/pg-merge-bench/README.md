# Postgres merge benchmark

How a `sql_database` pipeline from Postgres behaves inside the worker's memory
limit: an initial load of a large table, then incremental `merge` runs that
upsert a given number of changed rows. It records wall-clock, peak memory of
the worker and every child it starts, and how much of the Iceberg table each
run rewrote.

The run is the worker's own: `bench.py` builds the PipelineConfig a
Console-made Postgres pipeline has (one table, incremental on `updated_at`)
and passes it to `run_pipeline_isolated`, so it runs in the same short-lived
child as on a machine, under the same container limits as the dlt chart
gives the worker (`resources.limits` in workspace-gitops
`charts/dlt/values.yaml`: 640Mi, 1 CPU).

Needs Docker. Nothing here is a credential of anything real.

```sh
cd scripts/pg-merge-bench
./run.sh up
./run.sh seed 10000000                 # ~1.6 GB in Postgres, a few minutes
./run.sh run append pyarrow            # initial load
./run.sh update recent 1000            # change 1,000 rows of the last 30 days
./run.sh run merge                     # the incremental merge, sqlalchemy backend
./run.sh update uniform 100000         # change 100,000 rows anywhere
./run.sh run merge pyarrow
./run.sh down
```

Each `run` appends two lines to `results.log`:

- `BENCH`: status, rows, seconds, `peak_anon_mib` (the container cgroup's
  anonymous memory, sampled every 250 ms: what the OOM killer counts),
  `peak_rss_sum_mib` (summed RSS of every process; shared pages count twice),
  `cgroup_peak_mib` (`memory.peak`, page cache included), `oom_kills`.
- `STATS`: what the snapshots made during the run added and removed
  (`added-files-size`, `removed-files-size`, data files, records), and the
  table's totals after it.

`BENCH=<name>` gives a run its own dataset and dlt state, so two runs can go
side by side against one source (for instance one per backend). Every
dataset sees every `update`: the incremental cursor picks up whatever
changed since that dataset's last run.

`IMAGE`, `MEMORY`, `MEMORY_REQUEST`, `CPUS` and `TIMEOUT` override the
defaults. `MEMORY=8g` shows what a run needs when the limit is not what
stops it.

The `pyarrow` backend is passed as `SOURCES__SQL_DATABASE__BACKEND`, which
`sql_database` reads when the caller leaves `backend` out, as the worker
does. A table loaded by one backend cannot be merged into by the other: the
`sqlalchemy` backend's tables require dlt's `_dlt_load_id` and `_dlt_id`
columns, and `pyarrow` data has neither. Give each backend its own `BENCH`.

`CPUSET` (default `0,1`) pins the worker to two CPUs, as many as the machine
has: PyIceberg's and Arrow's thread pools size themselves from the CPUs a
process may use, not from its CPU limit, and with all of a 12-thread host
visible the same 1,000-row merge took ~60 MiB more and was OOM-killed. Two
runs side by side want different pairs.

`update` changes its rows one by one in random order, as an application's
updates arrive. The order matters: the worker sets no `ORDER BY`, so the rows
come back in the order they were written, and that is the order dlt cuts its
1,000-row upsert batches in. Rows changed in key order (one `UPDATE` over a
hash join does that) make each batch touch one or two files, the best case;
random order makes each batch touch every file its rows can be in.

The cost of a merge is in the load step, where dlt reads the whole load
package into memory and calls PyIceberg's `upsert` once per 1,000 rows; each
upsert rewrites every data file holding one of its rows. `STATS` is where
that shows.

`rows` is 0 for a run that only finished an earlier run's pending package:
the worker counts those rows from the package's files, which
`LOAD__DELETE_COMPLETED_JOBS` (on, as on a machine) has removed.

## Several tables in one pipeline

`TABLES` lists the source tables of the pipeline, and `run.sh seed-many
<rows>` makes three copies of the first `<rows>` rows of `orders` to list:

```sh
./run.sh seed-many 1000000
TABLES=orders_a,orders_b,orders_c BENCH=three ./run.sh run append pyarrow
TABLES=orders_a,orders_b,orders_c BENCH=three1 LOAD_WORKERS=1 ./run.sh run append pyarrow
```

dlt loads the tables of one package side by side, up to its
`load.workers` (20 by default; `LOAD_WORKERS` sets it). From 0.26.0 the
worker pins it to 1 over the environment, so `LOAD_WORKERS` changes nothing
there, and `BENCH`'s `load_workers` says so. `BENCH_TRACE=1`
adds an `ANON <time> <MiB>` line every second, the cgroup's anonymous
memory, to line up with the run's log.

`./run.sh three` is that case as one command: a fresh dataset (`BENCH`,
default `three`), the three tables, `append`, `pyarrow`. Run it after
`seed-many` on every change to the load path:

```sh
./run.sh seed 10000000 && ./run.sh seed-many 1000000
IMAGE=ghcr.io/fairtier/dlt-worker:0.26.0 ./run.sh three
```

### Results, 2026-12-25: 0.26.0

dlt-worker 0.26.0 (dlt 1.34.0, PyIceberg 0.12.0, pyarrow 26.0.1), built
locally from the release branch, against 0.25.1 (dlt 1.33.0) on the same host
in the same session, 640Mi, 1 CPU, pinned to two. Other builds and test runs
shared the host (`cpu_wait` up to 34 s); compare CPU seconds, and within a
pair rather than across.

| Case | Image | `load.workers` | Wall | CPU s | Peak anon | Result |
|---|---|---|---|---|---|---|
| 3 × 1M, `three` | 0.25.1 | 20 (dlt's default) | 76.7 s | 69.3 | 624 MiB | OOM-killed |
| 3 × 1M, `three` | 0.26.0 | 1, pinned | 113.4 s | 76.4 | 518 MiB | loaded, 3M rows |
| 10M, one table, `run append pyarrow` | 0.25.1 | 20 | 384.0 s | 305.6 | 545 MiB | loaded (host busy) |
| 10M, one table, `run append pyarrow` | 0.26.0 | 1, pinned | 224.4 s | 173.7 | 517 MiB | loaded |

The single-table rows are the smoke check against the 2026-12-19 numbers in
the platform repo's `docs/dlt-architecture.md` (10M, `pyarrow`, on 0.24.4: 3.6
min, 181 CPU s, 556 MiB peak): one table is one load job, so pinning the
workers changes nothing there, and 0.26.0 matches them. The 0.25.1 row ran
while the host was busiest (34 s of CPU wait), which is why it is the slowest.

## Spike: a two-phase merge

`spike.py` and `spike.sh` measure the merge designed in the platform repo's
`docs/plans/merge-at-real-size.md` before any of it is built: standalone, not
wired into dlt, against the same stack. It runs in the dlt-worker image, under
the same limits as the worker (640Mi, 1 CPU, pinned to two). `compact.py` runs
iceberg-maintenance's own compaction on a table, in its image, so the merge
meets the files a box's nightly job leaves: one row group of ~1M rows per
file.

```sh
./run.sh up && ./run.sh seed 10000000
BENCH=spike ./run.sh run append pyarrow
./spike.sh compact spike.orders                       # 50 files -> 10
./spike.sh py changes spike.orders --n 100000 --out c.parquet
./spike.sh py checksum spike.orders --changes c.parquet   # prints "expected"
./spike.sh merge spike.orders --changes c.parquet --chunk-rows 100000 --entry-mib 330
./spike.sh py verify spike.orders --expect <expected>
```

What the merge does is in `spike.py`'s docstring: gates, a key index, one
probe pass per key partition (K, from the memory budget or `--partitions`),
one streamed rewrite of every file with a match with its existing position
deletes applied, the package rows, one overwrite commit through the catalog.
DuckDB 2.0.1 is the oracle: `changes` picks the rows, `checksum` computes
what the table must hold afterwards (a sum of per-row hashes over every
column), and `verify` reads the table back with DuckDB and with PyIceberg and
compares both with it. `delete` makes merge-on-read deletes the way DuckFlight
does. `--no-commit` stops before the commit and deletes what it wrote, so
settings can be compared on one table state. `--entry-mib 330` holds ballast so
the merge starts where the worker's load would: the cgroup's anon memory when
a 10M-row append reaches its load step is 329-355 MiB (`BENCH_TRACE`).

Not covered, on purpose: composite and string keys, nested tables,
`hard_delete`, credential refresh, a `sqlalchemy`-backend table (the
`_dlt_` columns), a kill in the middle (the OOM-killed runs left their files
behind, unreachable, as designed).

### Results, 2026-12-25

dlt-worker 0.25.1 (dlt 1.33.0, PyIceberg 0.12.0, pyarrow 26.0.1, DuckDB
2.0.1), iceberg-maintenance 0.12.1, Lakekeeper 0.12.4. The table is the 10M
`orders` of `seed.sql` loaded with the `pyarrow` backend, then compacted into
10 files of 1M rows, one row group each, 33-35 MiB. Changes come in random
order. Peaks are the cgroup's anon memory at a 330 MiB entry, limit 640Mi;
*reserve* is what the merge added above its own level while it rewrote. Host
load varied (wall and CPU seconds of the 47 s run were taken on a host at load
12); compare CPU seconds.

**Memory on large files.**

| Changes | Reader | Chunk rows | K | Wall | CPU s | Peak | Reserve | Result |
|---|---|---|---|---|---|---|---|---|
| 100k uniform | `ArrowScan` (as designed) | 200k | 1 | 20.5 s | 17.7 | 540 at 94 entry | 355-368 | OOM-killed at 330 entry |
| 100k uniform | `ArrowScan` | 50k | 1 | 31.3 s | 26.2 | 492 at 97 entry | 305 | OOM-killed at 330 entry |
| 100k uniform | `ArrowScan`, no prefetch or pre-buffer | 200k | 1 | 19.1 s | 16.4 | 548 at 97 entry | 360 | not run at 330 |
| 100k uniform | streamed | 200k | 1 | 19.6 s | 16.4 | 592 | 192 | verified |
| 100k uniform | streamed | 50k | 1 | 32.7 s | 26.9 | 549 | 147 | not committed |
| 100k uniform | streamed | 200k | 4, forced | 20.7 s | 17.7 | 603 | 204 | verified |
| 3M uniform | streamed | 100k | 6, from the budget | 23.9 s | 19.9 | 544 | 166 | verified |
| 100k uniform | streamed | 100k | 1 | 47.2 s | 36.9 | 543 | 163 | verified |
| 100k recent | streamed | 100k | 1 | 13.5 s | 11.5 | 499 | 127 | verified, 5 of 100 files |
| 1k uniform, 55 files | streamed, gc per chunk | 100k | 1 | 72.4 s | 58.7 | 616 | 232 | verified |
| 1k uniform, 100 files | streamed | 100k | 1 | 50.7 s | 36.0 | 564 | 179 | not committed |

- PyIceberg's reader (`ArrowScan`, through `_task_to_record_batches`) scans a
  file with the dataset scanner, which decodes a whole row group before it
  yields the first batch of it: ~150-190 MiB of Arrow for a compacted 1M-row
  file, whatever the chunk size and with prefetch and pre-buffering off. The
  streamed reader (`--reader stream`, the default) reads the file with
  `ParquetFile.iter_batches`, page by page, and projects it with PyIceberg's
  own helpers; that alone took the reserve from ~360 to ~190 MiB.
- With 100k-row chunks the peak was 499-564 MiB, once 616 (the 55-file
  table); with 200k-row chunks 592-603. The headroom at 640Mi is tens of MiB,
  not the ~150 the design assumed.
- The design's Arrow hash join (`--probe join`) rebuilds its hash table for
  every probe batch: 3M keys (24 MB) took 236 MiB above the index and a 58 s
  probe. A binary search in the sorted partition took 14 MiB and 0.6 s. Reading the
  keys with `read_table` and checking them with `pc.count_distinct` took
  ~600 MiB for those 3M keys; streamed batches and a sort take ~125 MiB.
- The budget needs anon, not `memory.current`: page cache counts there, and
  at 640Mi it left a budget of 0.
- `gc.collect()` after every chunk cost 18 s of a 98 s run under cProfile on a
  table of 100 files (0.2 s each); the chunks are freed by reference counting anyway.
- Every rewrite splits a file into chunk-sized ones: 100k uniform changes made
  10 files into 100, and the smaller files compress worse (468 MB written for
  342 MB replaced). A merge into a table of 100 small files costs 2-3 times
  the CPU of one into 10.

**Bytes.** 100k uniform changes write 453-486 MB (more with smaller chunks) and make 342-354 MB
unreachable (all 10 files, the whole table); 100k recent ones write 23 MB and
make 23 MB unreachable. The current path took 80 min and wrote 56 GB for the
same 100k uniform changes.

**Deletes.** DuckDB deleted 1,099 rows (a range and a scattered set) in two
statements: 10 position delete files over 5 data files. A change set of 20,000
rows in those files, 50 of the deleted keys again (whose positions are then in
the existing deletes and in the merge's own) and 100 new rows rewrote the 5
files in 12.7 s, peak 564 MiB. DuckDB and PyIceberg read the expected
checksum, and none of the other deleted rows came back. The gates passed:
DuckDB wrote delete manifests only, the data manifests stayed PyIceberg's.
PyIceberg's `_combine_positional_deletes` tolerates duplicate positions (it is
an `is_in`; `[1,3,3,5]` and `[3,5,7]` over 0-9 keep `[0,2,4,6,8,9]`). After the
merge the 10 delete files name no live file, but they stay in the table's
metadata, and iceberg-maintenance skips the table from then on (`unsupported:
has delete files`): its exemption wants every data file newer than every
delete, and the 5 files the merge did not touch are older. A later merge into
that table works (the 55-file row above).

**Several tables at once** (`run.sh`, the worker's own run, `pyarrow`):

| Tables | `load.workers` | Wall | CPU s | Peak | Result |
|---|---|---|---|---|---|
| 3 × 3M | 20 (dlt's default) | 50 s | 43 | 567 | OOM-killed: all three loads start in the same second |
| 3 × 3M | 1 | 94.5 s | 79.7 | 537 | loaded, one table after another |
| 3 × 1M | 20 | 69 s | 62 | 634 | OOM-killed |
| 3 × 1M | 1 | 91.8 s | 79.2 | 526 | loaded |

**Commit path.** Every merge committed one `overwrite` snapshot through
Lakekeeper carrying its `dlt-worker.load` marker, in 0.1-1.1 s, and read back
identical in DuckDB and PyIceberg: eight committed merges, eight matching
checksums.
