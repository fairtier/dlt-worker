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
