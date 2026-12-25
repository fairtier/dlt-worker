"""What holds memory while a sql_database table is extracted and normalized.

Runs inside the dlt-worker image (run.sh mounts this directory at /bench):

    python /bench/extract_probe.py <table> <backend> <chunk_size> <stage>
        [--chunks N] [--fixed] [--buffer N] [--worker]

``stage`` is ``read`` (iterate the resource and drop each item: what the
source holds), ``extract`` (``pipeline.extract()`` to Parquet-bound files of
a local filesystem destination: the source plus dlt's writer) or
``normalize`` (extract, then the normalize step alone: its peak above where
extract left the process). ``--chunks`` stops after that many chunks
(``add_limit``). ``--fixed`` reads with the worker's loader (sql_chunks) at
exactly ``chunk_size`` rows a chunk and reports the rows' measured Python
bytes; without it, dlt's own loop. ``--buffer`` sets the extract writer's
``buffer_max_items``. Prints one JSON line: peak cgroup anon above the entry
level, sampled every 50 ms, and the time.
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

CGROUP = Path("/sys/fs/cgroup")
MIB = 1024 * 1024


def _anon() -> int:
    for line in (CGROUP / "memory.stat").read_text().splitlines():
        key, value = line.split()
        if key == "anon":
            return int(value)
    return 0


class Sampler(threading.Thread):
    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.peak = 0
        self._stop = threading.Event()

    def run(self) -> None:
        while not self._stop.is_set():
            self.peak = max(self.peak, _anon())
            self._stop.wait(0.05)

    def stop(self) -> int:
        self._stop.set()
        self.join()
        return self.peak


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("table")
    p.add_argument("backend")
    p.add_argument("chunk_size", type=int)
    p.add_argument("stage", choices=["read", "extract", "normalize"])
    p.add_argument("--buffer", type=int, default=0, help="data_writer.buffer_max_items")
    p.add_argument("--chunks", type=int, default=0, help="stop after this many chunks")
    p.add_argument(
        "--worker", action="store_true", help="the worker's own source builder"
    )
    p.add_argument(
        "--fixed",
        action="store_true",
        help="the worker's loader (sql_chunks), every chunk chunk_size rows: its hold per row",
    )
    a = p.parse_args()

    if a.buffer:
        os.environ["SOURCES__DATA_WRITER__BUFFER_MAX_ITEMS"] = str(a.buffer)
    os.environ.setdefault("RUNTIME__LOG_LEVEL", "WARNING")
    import dlt
    from dlt.sources.sql_database import sql_database

    from dlt_worker import pgurl

    url = pgurl.normalize_pg_connection_string(os.environ["SOURCE_URL"])
    measured: list[int] = []
    if a.worker:
        from dlt_worker.api_client import PipelineConfig
        from dlt_worker.pipeline_runner import _build_sql_database_source

        cfg = PipelineConfig(
            id="probe",
            name="probe",
            source_type="sql_database",
            source_config={"tables": [a.table], "backend": a.backend},
            source_credentials={"connection_string": os.environ["SOURCE_URL"]},
            dataset_name="probe",
            schedule=None,
            write_disposition="append",
            enabled=True,
        )
        source = _build_sql_database_source(cfg)
    else:
        kwargs: dict[str, Any] = {}
        if a.fixed:
            from dlt_worker import sql_chunks

            sql_chunks.FIRST_CHUNK_ROWS = a.chunk_size
            sql_chunks.HOLD_FACTOR = {k: 1e-9 for k in sql_chunks.HOLD_FACTOR}
            row_bytes = sql_chunks.row_bytes

            def recording(rows: Sequence[Any]) -> int:
                n = row_bytes(rows)
                measured.append(n)
                return n

            vars(sql_chunks)["row_bytes"] = recording
            kwargs["table_loader_class"] = sql_chunks.ByteBudgetTableLoader
        source = sql_database(
            credentials=url,
            table_names=[a.table],
            backend=a.backend,
            chunk_size=a.chunk_size,
            **kwargs,
        )
    if a.chunks:
        source = source.add_limit(a.chunks)

    entry = _anon()
    sampler = Sampler()
    sampler.start()
    started = time.monotonic()
    rows = 0
    if a.worker:
        # The buffers run_pipeline holds for a sql_database run.
        from dlt_worker.sql_chunks import writer_buffers

        buffers = writer_buffers("probe")
        buffers.__enter__()
    if a.stage == "read":
        for item in source.resources[a.table]:
            rows += getattr(item, "num_rows", None) or 1
            del item
    else:
        with tempfile.TemporaryDirectory(dir="/work") as d:
            pipe = dlt.pipeline(
                pipeline_name="probe",
                pipelines_dir=d,
                destination=dlt.destinations.filesystem(bucket_url=f"file://{d}/out"),
                dataset_name="probe",
            )
            info = pipe.extract(source, loader_file_format="parquet")
            rows = sum(
                m.items_count
                for metrics in info.metrics.values()
                for step in metrics
                for m in step["job_metrics"].values()
            )
            if a.stage == "normalize":
                # The normalize step alone: its peak above where extract left it.
                extract_peak = sampler.stop()
                entry = _anon()
                sampler = Sampler()
                sampler.start()
                pipe.normalize()
                print(f"EXTRACT_PEAK_MIB {extract_peak // MIB}", flush=True)
    seconds = time.monotonic() - started
    peak = sampler.stop()
    print(
        "PROBE "
        + json.dumps(
            {
                "table": a.table,
                "backend": a.backend,
                "chunk_size": a.chunk_size,
                "stage": a.stage,
                "buffer": a.buffer or "default",
                "rows": rows,
                "seconds": round(seconds, 1),
                "entry_mib": entry // MIB,
                "peak_mib": peak // MIB,
                "above_entry_mib": (peak - entry) // MIB,
                "row_bytes": max(measured) if measured else None,
                "hold_per_row_bytes": (peak - entry) // a.chunk_size,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
