"""One pipeline run the way the worker makes it, with its memory recorded.

Runs inside the dlt-worker image (run.sh mounts this directory at /bench):

    python /bench/bench.py run <disposition> [--backend sqlalchemy|pyarrow]
    python /bench/bench.py stats <since-epoch-ms>
    python /bench/bench.py drop

``run`` builds the PipelineConfig a Console-made Postgres pipeline has (one
table, incremental on updated_at) and hands it to run_pipeline_isolated, so
the run happens in the same short-lived child as on a machine. A thread in
this process samples the container's cgroup — the worker and every child it
starts — and prints one JSON line at the end.

``stats`` reads the table's snapshots from the catalog (metadata only) and
sums what the snapshots made after ``since`` added and removed: the
rewrite cost of a merge.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

CGROUP = Path("/sys/fs/cgroup")
DATASET = os.environ.get("BENCH_DATASET", "shop")
# One pipeline, several tables: BENCH_TABLES=orders_a,orders_b,orders_c
# (run.sh seed-many makes them). dlt loads the tables of one package in
# parallel, up to its load.workers (LOAD__WORKERS, 20 by default), in
# images before 0.26.0; from 0.26.0 the worker runs them one at a time.
TABLES = os.environ.get("BENCH_TABLES", "orders").split(",")


def _read_int(name: str) -> int:
    try:
        return int((CGROUP / name).read_text().split()[0])
    except (OSError, ValueError):
        return 0


def _anon() -> int:
    try:
        for line in (CGROUP / "memory.stat").read_text().splitlines():
            key, value = line.split()
            if key == "anon":
                return int(value)
    except OSError:
        pass
    return 0


def _rss_sum() -> int:
    """Summed VmRSS of every process in the container (its own pid namespace)."""
    total = 0
    for status in Path("/proc").glob("[0-9]*/status"):
        try:
            for line in status.read_text().splitlines():
                if line.startswith("VmRSS:"):
                    total += int(line.split()[1]) * 1024
                    break
        except OSError:
            continue
    return total


class Sampler(threading.Thread):
    def __init__(self, interval: float = 0.25) -> None:
        super().__init__(daemon=True)
        self.interval = interval
        self.max_anon = 0
        self.max_rss = 0
        self.max_current = 0
        self._stop = threading.Event()

    def run(self) -> None:
        # BENCH_TRACE=1: the cgroup's anon memory once a second, to line up
        # with the run's log (what it holds when the load step starts).
        trace = bool(os.environ.get("BENCH_TRACE"))
        last = 0.0
        while not self._stop.is_set():
            anon = _anon()
            if trace and time.time() - last >= 1:
                last = time.time()
                stamp = time.strftime("%H:%M:%S", time.gmtime(last))
                print(f"ANON {stamp} {anon // (1024 * 1024)}", flush=True)
            self.max_anon = max(self.max_anon, anon)
            self.max_rss = max(self.max_rss, _rss_sum())
            self.max_current = max(self.max_current, _read_int("memory.current"))
            self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()
        self.join()


def _cpu_stat(key: str) -> int:
    try:
        for line in (CGROUP / "cpu.stat").read_text().splitlines():
            name, value = line.split()
            if name == key:
                return int(value)
    except OSError:
        pass
    return 0


def _cpu_pressure_total() -> int:
    """Microseconds some task in the container waited for a CPU."""
    try:
        first = (CGROUP / "cpu.pressure").read_text().splitlines()[0]
        return int(first.rsplit("total=", 1)[1])
    except (OSError, IndexError, ValueError):
        return 0


def _oom_kills() -> int:
    try:
        for line in (CGROUP / "memory.events").read_text().splitlines():
            key, value = line.split()
            if key == "oom_kill":
                return int(value)
    except OSError:
        pass
    return 0


def _worker_version() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("dlt-worker")
    except PackageNotFoundError:
        return "unknown"


def _load_workers() -> str:
    """dlt's load.workers in the run. From 0.26.0 the worker pins it to 1
    over the environment; before, LOAD__WORKERS or dlt's default of 20.
    Read without importing the worker's runner: that would bring dlt into
    this process, whose memory the sampler counts."""
    try:
        major, minor = (int(p) for p in _worker_version().split(".")[:2])
    except ValueError:
        major, minor = 0, 0
    if (major, minor) >= (0, 26):
        return "1 (pinned by the worker)"
    return os.environ.get("LOAD__WORKERS", "default (20)")


def run(disposition: str, backend: str) -> None:
    if backend != "sqlalchemy":
        # sql_database takes `backend` from config when the caller leaves it
        # out, as the worker does.
        os.environ["SOURCES__SQL_DATABASE__BACKEND"] = backend

    from dlt_worker import config
    from dlt_worker.api_client import PipelineConfig
    from dlt_worker.run_isolation import run_pipeline_isolated

    config.load()
    cfg = PipelineConfig(
        id="bench",
        name=f"orders_{DATASET}",
        source_type="sql_database",
        source_config={
            "tables_config": [
                {"name": table, "incremental": {"cursor_path": "updated_at"}}
                for table in TABLES
            ]
        },
        source_credentials={"connection_string": os.environ["SOURCE_URL"]},
        dataset_name=DATASET,
        schedule=None,
        write_disposition=disposition,  # ty: ignore[invalid-argument-type]
        enabled=True,
    )
    sampler = Sampler()
    sampler.start()
    started = time.monotonic()
    report = run_pipeline_isolated(cfg)
    seconds = time.monotonic() - started
    sampler.stop()
    mib = 1024 * 1024
    print(
        "BENCH "
        + json.dumps(
            {
                "disposition": disposition,
                "backend": backend,
                "tables": len(TABLES),
                "image": _worker_version(),
                "load_workers": _load_workers(),
                "status": report.status,
                "rows": report.rows_loaded,
                "seconds": round(seconds, 1),
                # CPU time the container used, and time something in it was
                # runnable but did not run (cpu.pressure): on a busy host the
                # wall-clock alone overstates what a quiet 1-CPU worker takes.
                "cpu_seconds": round(_cpu_stat("usage_usec") / 1e6, 1),
                "cpu_wait_seconds": round(_cpu_pressure_total() / 1e6, 1),
                "peak_anon_mib": round(sampler.max_anon / mib),
                "peak_rss_sum_mib": round(sampler.max_rss / mib),
                "cgroup_peak_mib": round(_read_int("memory.peak") / mib),
                "limit_mib": round(_read_int("memory.max") / mib)
                if (CGROUP / "memory.max").read_text().strip() != "max"
                else None,
                "oom_kills": _oom_kills(),
                "error": (report.error_message or "")[:2000],
            }
        ),
        flush=True,
    )


def _catalog() -> Any:
    from pyiceberg.catalog import load_catalog

    return load_catalog(
        "bench",
        type="rest",
        uri=os.environ["LAKEKEEPER_URL"] + "/catalog",
        warehouse=os.environ["LAKEKEEPER_WAREHOUSE"],
    )


def drop() -> None:
    """Drop every table of the dataset, dlt's own included, and their files."""
    from pyiceberg.exceptions import NoSuchNamespaceError

    catalog = _catalog()
    try:
        identifiers = catalog.list_tables(DATASET)
    except NoSuchNamespaceError:
        return  # nothing loaded into this dataset yet
    for identifier in identifiers:
        catalog.purge_table(identifier)
        print("dropped", ".".join(identifier))


def stats(since_ms: int) -> None:
    for name in TABLES:
        _stats(name, since_ms)


def _stats(name: str, since_ms: int) -> None:
    table = _catalog().load_table(f"{DATASET}.{name}")
    keys = (
        "added-data-files",
        "deleted-data-files",
        "added-records",
        "deleted-records",
        "added-files-size",
        "removed-files-size",
    )
    sums = dict.fromkeys(keys, 0)
    snapshots = [s for s in table.snapshots() if s.timestamp_ms >= since_ms]
    for snapshot in snapshots:
        summary = snapshot.summary.additional_properties if snapshot.summary else {}
        for key in keys:
            sums[key] += int(summary.get(key, 0))
    current = table.current_snapshot()
    total = current.summary.additional_properties if current and current.summary else {}
    print(
        "STATS "
        + json.dumps(
            {
                "table": name,
                "snapshots": len(snapshots),
                **sums,
                "total-data-files": int(total.get("total-data-files", 0)),
                "total-records": int(total.get("total-records", 0)),
                "total-files-size": int(total.get("total-files-size", 0)),
            }
        ),
        flush=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("disposition", choices=["append", "replace", "merge"])
    r.add_argument("--backend", default="sqlalchemy")
    s = sub.add_parser("stats")
    s.add_argument("since_ms", type=int)
    sub.add_parser("drop")
    args = parser.parse_args()
    if args.cmd == "run":
        run(args.disposition, args.backend)
    elif args.cmd == "stats":
        stats(args.since_ms)
    else:
        drop()


if __name__ == "__main__":
    sys.exit(main())
