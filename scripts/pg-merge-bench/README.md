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

The backend goes into the pipeline's `source_config.backend`, which the
worker reads from 0.27.0, and into `SOURCES__SQL_DATABASE__BACKEND` for older
images, which leave `backend` out so that `sql_database` reads it from config.
Before 0.27.0 a table loaded by one backend could not be merged into by the
other (the `sqlalchemy` backend's tables required dlt's `_dlt_load_id` and
`_dlt_id`, and `pyarrow` data has neither); from 0.27.0 it can, both ways.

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

Before 0.27.0 the cost of a merge was in the load step, where dlt read the
whole load package into memory and called PyIceberg's `upsert` once per 1,000
rows, each rewriting every data file holding one of its rows. From 0.27.0 the
worker's own merge rewrites each such file once (see "The merge" below).
`STATS` is where either shows.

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

## The merge

The worker's own merge (0.27.0, `src/dlt_worker/iceberg_merge.py`, the
worker's README "Merge") under the chart's limits. `verify` checks a dataset
against Postgres after every run: count, distinct keys and sums over the
columns `update` changes, read by DuckDB through the catalog (deletes applied
by path) and by PyIceberg (by pairing); all three must agree.

```sh
./run.sh seed 10000000 && ./run.sh seed-many 1000000 && ./run.sh seed-wide 2000000
BENCH=mpa ./run.sh run merge pyarrow && BENCH=mpa ./run.sh verify     # initial
./run.sh update uniform 100000 && BENCH=mpa ./run.sh run merge pyarrow && BENCH=mpa ./run.sh verify
BENCH=mpa ./run.sh run merge sqlalchemy                               # backend switch
./spike.sh py delete mpa.orders --where "id % 1000 = 7" --save d.parquet
BENCH=mpa ./run.sh verify d.parquet                                   # deleted rows stay gone
TABLES=orders_a,orders_b,orders_c BENCH=three_m ./run.sh run merge pyarrow
TABLE=orders_a ./run.sh update uniform 10000                          # per table
TABLES=wide BENCH=wide WORKER_ENV="-e SOURCES__SQL_DATABASE__CHUNK_SIZE=10000" ./run.sh run merge pyarrow
BENCH=nest ./run.sh nested 0 200000 && BENCH=nest ./run.sh nested-verify 0 200000
BENCH=nest ./run.sh nested 1 200000 20000 && BENCH=nest ./run.sh nested-verify 1 200000 20000
./run.sh sts 900 && WAREHOUSE=short BUCKET=short BENCH=sts CPUS=0.02 CREDENTIAL_REFRESH=300 ./run.sh run merge pyarrow
WORKER_NAME=k BENCH=mpa ./run.sh run merge &  sleep 60; docker kill k  # then run again
```

`nested <round> <orders> <changes>` loads generated orders (0-5 items, each
with 0-2 notes; round 0 all orders, round r `changes` of them, rewritten with
new lists) through the worker's patched dlt; `nested-verify` checks the three
tables against what the generator says they must hold: no child of an old
version, none whose root is gone. `sts <seconds>` adds a warehouse `short`
on its own bucket whose vended credentials last that long (MinIO's minimum is
900 s). `WORKER_ENV` passes dlt config to the worker.

### Results, 2026-12-25: 0.27.0

Built locally from the merge branch (dlt 1.34.0, PyIceberg 0.12.0, pyarrow
26.0.1), iceberg-maintenance 0.13.0, Lakekeeper 0.12.4, 640Mi, 1 CPU pinned
to two, other engineers' test suites on the host. Every row below verified
(DuckDB, PyIceberg and Postgres agree). The wide rows ran with
`SOURCES__SQL_DATABASE__CHUNK_SIZE=10000` (below). Peak is the
cgroup's anon memory at 250 ms, of the whole run (extract and normalize
included); "merge" is the merge step's own time from its log.

| Case | Wall | Merge | Peak anon | Files rewritten | Written / made unreachable |
|---|---|---|---|---|---|
| 10M initial, `pyarrow` | 92 s | 28 s | 402 MiB | 0 (10 written) | 446 MB / 0 |
| 10M initial, `sqlalchemy` | 497 s | 19 s | 456 MiB | 0 (12 written) | 595 MB / 0 |
| 1k recent | 17 s | 2.0 s | 356 MiB | 2 of 11 | 55 MB / 54 MB |
| 1k uniform | 36 s | 19.9 s | 368 MiB | 10 of 11 | 460 MB / 447 MB |
| 100k recent | 13 s | 2.7 s | 390 MiB | 4 of 12 | 56 MB / 55 MB |
| 100k uniform | 24 s | 14.9 s | 383 MiB | 13 of 13 | 468 MB / 460 MB |
| switch: `pyarrow` table, `sqlalchemy` run, 1k | 14 s | 3.5 s | 366 MiB | 5 of 15 | 61 MB / 61 MB |
| switch: `sqlalchemy` table, `pyarrow` run, 2k | 14 s | 4.2 s | 383 MiB | 2 of 13 | 60 MB / 60 MB |
| after a DuckDB DELETE of 10k rows (position deletes in every file), 395k changes | 31 s | 16.2 s | 402 MiB | 15 of 15 | 472 MB / 468 MB |
| then iceberg-maintenance 0.13.0 | | | | compacted 16 → 11 | |
| then 1k recent | 12 s | 3.1 s | 377 MiB | 3 of 12 | 117 MB / 92 MB |
| 3 × 1M initial, one package | 28 s | 3 × 1.2 s | 532 MiB | 0 | 3 × 45 MB / 0 |
| 3 × 10k uniform | 16 s | 3 × 1.5-1.7 s | 367 MiB | 1 of 1 each | 3 × 47 MB / 45 MB |
| wide (65 columns, ~1.2 KB a row) 2M initial, `pyarrow` | 139 s | 24 s | 453 MiB | 0 (19 written) | 1161 MB / 0 |
| wide 100k uniform | 51 s | 37.6 s | 519 MiB (merge step 503) | 19 of 19 | 1255 MB / 1161 MB |
| wide 1k recent | 26 s | 16.5 s | 513 MiB (merge step 508) | 7 of 19 | 444 MB / 463 MB |
| wide 2M initial, `sqlalchemy` | 630 s | 24 s | 523 MiB (merge step 455) | 0 (19 written) | 1230 MB / 0 |
| wide 100k uniform, `sqlalchemy` | 119 s | 60.1 s | 534 MiB (merge step 521) | 19 of 19 | 1301 MB / 1230 MB |
| wide 1k recent, `sqlalchemy` | 28 s | 16.8 s | 538 MiB (merge step 532) | 8 of 19 | 531 MB / 546 MB |
| nested, 200k orders (500k items, 500k notes) | 28 s | | 237 MiB | | |
| nested, 3 rounds of 20k changed orders | 10-14 s | | 248-253 MiB | | |
| a kill 8 s into a 100k uniform rewrite (`sqlalchemy` table), then the rerun | 22 s | 16.7 s | 392 MiB | 13 of 13 | the killed run's 7 files (272 MB) are orphans |
| iceberg-maintenance compacts during a slowed (0.25 CPU) 100k rewrite | 217 s | 79 s | 436 MiB | conflict, files deleted, dlt retried: 13 of 13 | 598 MB / 479 MB |
| credentials valid 900 s, a 200k uniform merge slowed to 0.02 CPU, `CREDENTIAL_REFRESH=300` | 1650 s | 1068 s | 382 MiB | 10 of 10 | 472 MB / 470 MB; re-opened at 7 and 6 min, at file boundaries |

The 100k uniform case was 80 minutes and 56 GB written with dlt's merge
(`docs/dlt-architecture.md` in the platform repo, 2026-12-19); the initial
10M merge was OOM-killed.

What the numbers say:

- **What a merge makes unreachable is the files it touches**, whole: 100k
  changes spread over a 10M-row table replace the whole table (~460 MB) once,
  and 1k recent ones the last one or two files. That stays in storage until
  the snapshots expire (7 days) and the orphan sweep, off unless armed, takes
  it. A kill leaves what the killed attempt wrote, reachable from nothing.
- **The wide table's merge fits, with ~100-120 MiB to spare (merge step
  503-532 MiB, sampled each second); its extract at dlt's default chunk does
  not.** The merge step's peak is the rewrite of one wide file (65 columns,
  ~60 MB) whatever the package size: 1k changes peak as high as 100k. At `sql_database`'s default `chunk_size` (50,000
  rows) every run on the wide table, `append` on the released 0.26.0
  included, was OOM-killed in extract after 6-12 s at 611-636 MiB, with either
  backend, before any merge ran. With 10,000-row chunks the same table loads
  and merges at a 453-538 MiB peak, `sqlalchemy` (two more string columns)
  the higher. That is not the merge's: from 0.29.0 the worker sizes the chunks
  by bytes, and the default config loads and merges it ("Extract" below).
- **Initial merges** make K passes over the keys for the duplicate check
  (20 at 10M keys) and probe nothing; the cost over an append is ~20-30 s.
- **The maintenance race** costs one retry: the merge's commit finds the head
  moved, deletes what it wrote and dlt runs the job again.

## Extract

What a `sql_database` chunk holds, and the worker's chunks sized by bytes
(0.29.0, `src/dlt_worker/sql_chunks.py`, the worker's README "Supported source
types"). `run.sh probe` runs `extract_probe.py` in the image without a limit
(4g; `MEMORY_PROBE` sets it) and prints the peak anon above the process's
entry: `read` iterates the resource, `extract` adds dlt's writer, `normalize`
runs normalize after it and reports its own peak.

```sh
./run.sh seed-wide 2000000
./run.sh probe wide pyarrow 50000 read --chunks 4             # dlt's own loop
./run.sh probe wide sqlalchemy 10000 normalize --chunks 20 --fixed --buffer 1
TABLES=wide BENCH=wide BENCH_TRACE=1 ./run.sh run merge pyarrow   # default config
```

`--fixed` reads with the worker's loader at exactly `chunk_size` rows and
reports `row_bytes`, the widest sampled row's Python size (`sys.getsizeof` of
the row and its values): 4,596 for `wide`, 577-582 for `orders`. To run the
branch's code in a released image, mount it: `WORKER_ENV="-v
$PWD/../../src:/src:ro -e PYTHONPATH=/src"`.

### Results, 2026-12-25

200,000 rows a case, peak anon above entry in MiB. Other agents' builds and
tests shared the host; times are for comparing within a row.

| Table, backend | Loop | 1k | 10k | 25k | 50k | 200k |
|---|---|---|---|---|---|---|
| wide, `pyarrow`, read | dlt's | | 233 | | 924 | |
| wide, `pyarrow`, read | worker's | 72 | 222 | 391 | 701 | |
| wide, `sqlalchemy`, read | dlt's | | 164 | | 828 | |
| wide, `sqlalchemy`, read | worker's | 16 | 161 | 408 | 820 | |
| orders, `pyarrow`, read | worker's | | 80 | | 138 | 376 |
| orders, `sqlalchemy`, read | worker's | | 22 | | 119 | 488 |
| wide, `pyarrow`, extract | worker's | (2k) 102 | 208 | 388 | | |
| wide, `sqlalchemy`, extract | worker's | (2k) 69 | 182 | 440 | | |

- **What holds the memory is the chunk's rows**, not dlt's writer: reading
  alone holds 2.7-2.8 times the rows' Python size with `pyarrow` (the
  driver's copy, the tuples, the Arrow table) and 3.7-4.4 with `sqlalchemy`
  (a dict a row on top); the extract's writer adds 0-30 MiB, since it writes
  a chunk of 5,000 rows or more as it arrives. At dlt's 50,000 rows the wide
  table holds 820-920 MiB reading alone. dlt's `file_max_bytes` and extract
  workers do not touch it. The worker's loop drops a chunk's rows before it
  fetches the next (dlt's keeps them in its loop variables): 924 → 701 MiB
  for `pyarrow` at 50k, nothing for `sqlalchemy`.
- **`sqlalchemy`'s peak is normalize.** It reads the extract's file a line,
  one chunk, at a time, as dicts, and normalizes them into Parquet;
  absolute peaks (entry ~91 MiB) extract / normalize: 5k 190 / 273, 10k 272 /
  352, 20k 438 / 456. In a whole run normalize also starts where the extract
  left the heap, which is why `sqlalchemy`'s factor is 6, not 4.5.

Whole runs, 640Mi, 1 CPU pinned to two, the 2M-row `wide`, `merge`, the
default config (no `chunk_size`), every row verified against Postgres through
DuckDB and PyIceberg:

| Case | Image | Chunk rows | Wall | Peak anon | Result |
|---|---|---|---|---|---|
| initial, `pyarrow` | 0.27.0 | 50,000 | 5.2 s | 601 MiB | OOM-killed in extract |
| initial, `sqlalchemy`, factor 4.5, no heap trim | branch | 13,765 | 578 s | 611 MiB | OOM-killed in normalize |
| initial, `sqlalchemy`, factor 4.5, heap trimmed | branch | 13,765 | 718 s | 630 MiB | loaded; merge began at 478 MiB |
| initial, `pyarrow` | 0.29.0 build | 20,533 | 96.7 s | 510 MiB | loaded, 19 files |
| initial, `sqlalchemy` | 0.29.0 build | 10,338 | 662 s | 544 MiB | loaded, 19 files |
| 100k uniform, `pyarrow` | 0.29.0 build | 20,533 | 54.4 s | 503 MiB | merged, 19 of 19 files rewritten |
| 100k uniform, `sqlalchemy` | 0.29.0 build | 10,338 | 74.2 s | 544 MiB | merged, 19 of 19 files rewritten |

The narrow 10M `orders` keeps 50,000-row chunks (its rows fit ~80,000 with
`sqlalchemy`, ~160,000 with `pyarrow`), so 0.29.0 changes nothing there:

| 10M initial `merge` | 0.27.0 | 0.29.0 build |
|---|---|---|
| `pyarrow` | 76.8 s, 411 MiB | 76.3 s, 393 MiB |
| `sqlalchemy` | 445.0 s, 447 MiB | 434.1 s, 446 MiB |

The 0.29.0 build of the rows above predates three changes that act only on
chunks under 5,000 rows or outside a run (normalize's buffer, the buffers put
back after the run, the pyarrow-import guard); the wide `pyarrow` initial
on the final build: 110.0 s, 525 MiB, verified.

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
