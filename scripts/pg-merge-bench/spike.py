"""Spike: a two-phase merge of one load package into a large Iceberg table.

Not the worker's merge, and not wired into dlt: a standalone run of the
design in the FairTier platform repo, docs/plans/merge-at-real-size.md, to
measure whether it fits the dlt chart's limits (640Mi, 1 CPU pinned to 2) before any of
it is built. Runs inside the dlt-worker image (spike.sh mounts this directory
at /bench and a work volume at /work):

    spike.py changes NS.T --n N [--where SQL] [--new M] [--reinsert M] --out F
    spike.py delete NS.T --where SQL [--save F]      DuckDB DELETE (merge-on-read)
    spike.py checksum NS.T [--changes F]             DuckDB: now, and after F merges
    spike.py verify NS.T --expect COUNT:SUM [--deleted F --changes F]
    spike.py merge NS.T --changes F [--partitions K] [--chunk-rows N]
                    [--entry-mib M] [--reader R] [--probe P] [--no-commit]
    spike.py inspect NS.T

``changes`` and the checksums use DuckDB 2.0.1 (the image's) as the oracle:
it reads the table through the catalog with every delete applied. ``merge``
is the thing under test:

1. Gates: the worker's iceberg_merge_guard (every delete PyIceberg must apply
   is paired with its data file), no equality deletes, and
   iceberg-maintenance's manifest check (PyIceberg rewrites the manifests
   holding a replaced file, and cannot rewrite those it mis-decodes).
2. Key index: only the key column of the package, split into K hash
   partitions when it does not fit the memory budget (forced with
   --partitions). A key twice in the package is refused.
3. Probe, one pass per partition: per data file whose key bounds overlap the
   partition, read only the key column with NO deletes applied, so the row
   index is the file position, look each key up in the sorted partition
   (--probe join: the design's Arrow hash join instead) and set the matched
   positions in a per-file mask (one byte per row).
4. Rewrite, once: each file with a match is streamed with its existing
   position deletes AND the matched positions applied, and written in chunks
   of --chunk-rows; then the package rows. All of it outside a transaction.
   --reader stream (default) reads a file page by page through PyIceberg's
   projection helpers; --reader pyiceberg is the design's ArrowScan, which
   decodes a whole row group first; --reader bounded is ArrowScan with its
   prefetch and pre-buffering switched off, which does not change that.
5. Commit, once: on a freshly loaded table whose snapshot is still the one
   the merge was planned on, one overwrite that removes every rewritten file
   and adds every written one, PyIceberg's inner retry off. The snapshot
   carries a marker property a retry could look for.

It prints one ``SPIKE`` JSON line: per-phase seconds and memory peaks (cgroup
anon, what the OOM killer counts), the measured rewrite_reserve and
join_overhead, and bytes written and made unreachable. --entry-mib holds
ballast so the merge starts where the worker's load child would (~330 MiB).

Simplifications a real merge cannot make, all named in the README: one
integer key, no nested tables, no hard_delete, no credential refresh, the
schema of the package equal to the table's.
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import os
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

CGROUP = Path("/sys/fs/cgroup")
WORK = Path(os.environ.get("SPIKE_WORK", "/work"))
MIB = 1024 * 1024
CATALOG_URI = os.environ.get("LAKEKEEPER_URL", "http://lakekeeper:8181") + "/catalog"
WAREHOUSE = os.environ.get("LAKEKEEPER_WAREHOUSE", "demo")
KEY = "id"
MARKER = "dlt-worker.load"

# The orders table of seed.sql, as the pyarrow backend lands it.
COLUMNS = (
    "id",
    "customer_id",
    "status",
    "amount",
    "currency",
    "quantity",
    "sku",
    "note",
    "created_at",
    "updated_at",
)


# --- memory -----------------------------------------------------------------


def _read_int(name: str) -> int:
    try:
        return int((CGROUP / name).read_text().split()[0])
    except (OSError, ValueError):
        return 0


def _stat(file: str, key: str) -> int:
    try:
        for line in (CGROUP / file).read_text().splitlines():
            name, value = line.split()[:2]
            if name == key:
                return int(value)
    except (OSError, ValueError):
        pass
    return 0


def _anon() -> int:
    return _stat("memory.stat", "anon")


def _limit() -> int | None:
    try:
        raw = (CGROUP / "memory.max").read_text().strip()
    except OSError:
        return None
    return None if raw == "max" else int(raw)


class Phases(threading.Thread):
    """Samples cgroup anon every 50 ms and keeps the peak of each phase."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.current = "start"
        self.peaks: dict[str, int] = {}
        self.entry: dict[str, int] = {}
        self.seconds: dict[str, float] = {}
        self._since = time.monotonic()
        self._stop = threading.Event()

    def phase(self, name: str) -> None:
        now = time.monotonic()
        self.seconds[self.current] = self.seconds.get(self.current, 0.0) + (
            now - self._since
        )
        self._since = now
        self.current = name
        anon = _anon()
        self.entry.setdefault(name, anon)
        self.peaks[name] = max(self.peaks.get(name, 0), anon)

    def run(self) -> None:
        while not self._stop.is_set():
            anon = _anon()
            self.peaks[self.current] = max(self.peaks.get(self.current, 0), anon)
            self._stop.wait(0.05)

    def stop(self) -> None:
        self.phase("done")
        self._stop.set()
        self.join()


def _release(collect: bool = True) -> None:
    """The worker's release_memory: gc, the Arrow pool, glibc's arenas.

    ``collect=False`` skips the gc pass, which costs ~0.2 s on a process that
    holds a table's metadata (measured: 18 s of a 98 s rewrite, once per
    chunk). Arrow buffers are freed by reference counting, not by gc.
    """
    import ctypes
    import gc

    import pyarrow as pa

    if collect:
        gc.collect()
    pa.default_memory_pool().release_unused()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        pass


# --- catalog and DuckDB -----------------------------------------------------


def _catalog() -> Any:
    from pyiceberg.catalog import load_catalog

    return load_catalog("bench", type="rest", uri=CATALOG_URI, warehouse=WAREHOUSE)


def _duck() -> Any:
    import duckdb

    con = duckdb.connect()
    con.execute(f"SET extension_directory = '{WORK}/duckdb-ext'")
    con.execute("SET TimeZone = 'UTC'")
    for ext in ("iceberg", "httpfs", "avro"):
        con.execute(f"INSTALL {ext}; LOAD {ext}")
    con.execute(
        f"ATTACH '{WAREHOUSE}' AS lake (TYPE iceberg, ENDPOINT '{CATALOG_URI}',"
        " AUTHORIZATION_TYPE 'none')"
    )
    return con


def _lake(name: str) -> str:
    return "lake." + name


# Order-independent: a sum of per-row hashes over every column, each cast to
# text so that readers which disagree on a physical type still agree.
_ROW_HASH = "hash(" + ", ".join(f"{c}::VARCHAR" for c in COLUMNS) + ")::HUGEINT"
_CHECKSUM = f"SELECT count(*) AS n, sum({_ROW_HASH})::VARCHAR AS h FROM "


# --- oracle commands ----------------------------------------------------------


def changes(args: argparse.Namespace) -> None:
    """A change set: n existing rows changed, m new ones, r deleted ones back.

    Written in random row order, as an application's updates arrive.
    """
    con = _duck()
    t = _lake(args.table)
    where = f"WHERE {args.where}" if args.where else ""
    con.execute(
        f"CREATE TEMP TABLE picks AS SELECT id FROM (SELECT id FROM {t} {where})"
        f" USING SAMPLE reservoir({args.n} ROWS) REPEATABLE ({args.seed})"
    )
    (max_id,) = con.execute(f"SELECT max(id) FROM {t}").fetchone() or (0,)
    parts = [
        f"""SELECT t.id, t.customer_id, 'returned' AS status,
                   (t.amount + 1)::DECIMAL(12, 2) AS amount, t.currency,
                   t.quantity, t.sku, t.note, t.created_at,
                   now()::TIMESTAMPTZ AS updated_at
            FROM {t} t SEMI JOIN picks USING (id)"""
    ]
    if args.new:
        parts.append(
            f"""SELECT {max_id} + i AS id, (i % 200000)::BIGINT, 'new',
                       (i % 1000)::DECIMAL(12, 2), 'EUR', (1 + i % 7)::BIGINT,
                       'SKU-NEW', md5(i::VARCHAR), now()::TIMESTAMPTZ,
                       now()::TIMESTAMPTZ
                FROM range(1, {args.new} + 1) r(i)"""
        )
    if args.reinsert:
        deleted = WORK / args.deleted
        parts.append(
            f"""SELECT id, customer_id, 'reinserted', amount, currency, quantity,
                       sku, note, created_at, now()::TIMESTAMPTZ
                FROM read_parquet('{deleted}')
                USING SAMPLE reservoir({args.reinsert} ROWS) REPEATABLE ({args.seed})"""
        )
    out = WORK / args.out
    con.execute(
        f"COPY (SELECT * FROM ({' UNION ALL '.join(parts)}) ORDER BY random())"
        f" TO '{out}' (FORMAT parquet)"
    )
    (n,) = con.execute(f"SELECT count(*) FROM read_parquet('{out}')").fetchone() or (0,)
    print(f"CHANGES {json.dumps({'file': str(out), 'rows': n})}", flush=True)


def delete(args: argparse.Namespace) -> None:
    """DuckDB DELETEs: merge-on-read, so they leave position delete files."""
    con = _duck()
    t = _lake(args.table)
    if args.save:
        where = " OR ".join(f"({w})" for w in args.where)
        con.execute(
            f"COPY (SELECT * FROM {t} WHERE {where}) TO '{WORK / args.save}'"
            " (FORMAT parquet)"
        )
    for w in args.where:
        (n,) = con.execute(f"DELETE FROM {t} WHERE {w}").fetchone() or (0,)
        print(f"DELETE {json.dumps({'where': w, 'rows': n})}", flush=True)


def checksum(args: argparse.Namespace) -> None:
    """The table now and, given a change set, what it must hold after it."""
    con = _duck()
    t = _lake(args.table)
    now = con.execute(_CHECKSUM + t).fetchone()
    out: dict[str, Any] = {"now": f"{now[0]}:{now[1]}" if now else None}
    if args.changes:
        c = f"read_parquet('{WORK / args.changes}')"
        after = con.execute(
            f"{_CHECKSUM} (SELECT * FROM {t} t WHERE NOT EXISTS"
            f" (SELECT 1 FROM {c} c WHERE c.id = t.id)"
            f" UNION ALL SELECT {', '.join(COLUMNS)} FROM {c})"
        ).fetchone()
        out["expected"] = f"{after[0]}:{after[1]}" if after else None
    print(f"CHECKSUM {json.dumps(out)}", flush=True)


def verify(args: argparse.Namespace) -> None:
    """Read the table back with DuckDB and with PyIceberg; compare."""
    con = _duck()
    t = _lake(args.table)
    duck_row = con.execute(_CHECKSUM + t).fetchone()
    duck = f"{duck_row[0]}:{duck_row[1]}" if duck_row else ""

    table = _catalog().load_table(args.table)
    reader = table.scan().to_arrow_batch_reader()
    py_row = con.execute(_CHECKSUM + "reader").fetchone()
    py = f"{py_row[0]}:{py_row[1]}" if py_row else ""

    out: dict[str, Any] = {
        "expected": args.expect,
        "duckdb": duck,
        "pyiceberg": py,
        "ok": duck == py == args.expect,
    }
    if args.deleted:
        # Rows deleted before the merge that the change set did not bring back.
        d = f"read_parquet('{WORK / args.deleted}')"
        keep_out = f"id IN (SELECT id FROM {d})"
        if args.changes:
            keep_out += (
                f" AND id NOT IN (SELECT id FROM read_parquet('{WORK / args.changes}'))"
            )
        out["resurrected_duckdb"] = (
            con.execute(f"SELECT count(*) FROM {t} WHERE {keep_out}").fetchone() or (0,)
        )[0]
        reader = table.scan().to_arrow_batch_reader()  # noqa: F841
        out["resurrected_pyiceberg"] = (
            con.execute(f"SELECT count(*) FROM reader WHERE {keep_out}").fetchone()
            or (0,)
        )[0]
        out["ok"] = (
            out["ok"] and out["resurrected_duckdb"] == out["resurrected_pyiceberg"] == 0
        )
    print(f"VERIFY {json.dumps(out)}", flush=True)
    if not out["ok"]:
        sys.exit(1)


def inspect(args: argparse.Namespace) -> None:
    """Data files, their row groups and sizes, and the delete files."""
    import pyarrow.parquet as pq

    table = _catalog().load_table(args.table)
    tasks = list(table.scan().plan_files())
    files = []
    for task in tasks:
        with table.io.new_input(task.file.file_path).open() as f:
            meta = pq.ParquetFile(f).metadata
        files.append(
            {
                "rows": task.file.record_count,
                "mib": round(task.file.file_size_in_bytes / MIB, 1),
                "row_groups": meta.num_row_groups,
                "deletes": len(task.delete_files),
            }
        )
    snapshot = table.current_snapshot()
    summary = (
        snapshot.summary.additional_properties if snapshot and snapshot.summary else {}
    )
    print(
        "INSPECT "
        + json.dumps(
            {
                "files": len(files),
                "rows": sum(f["rows"] for f in files),
                "mib": round(sum(f["mib"] for f in files), 1),
                "max_file_rows": max((f["rows"] for f in files), default=0),
                "max_row_groups": max((f["row_groups"] for f in files), default=0),
                "delete_files": len(
                    {d.file_path for t in tasks for d in t.delete_files}
                ),
                "snapshots": len(table.metadata.snapshots),
                "summary": {
                    k: summary.get(k)
                    for k in (
                        "operation",
                        MARKER,
                        "total-delete-files",
                        "total-position-deletes",
                    )
                    if k in summary
                }
                | {
                    "operation": snapshot.summary.operation.value
                    if snapshot and snapshot.summary
                    else None
                },
                "per_file": files if args.verbose else None,
            }
        ),
        flush=True,
    )


# --- the merge ----------------------------------------------------------------


def _trace(what: str, nbytes: int) -> None:
    """SPIKE_TRACE=1: one line per chunk, to tell the Arrow pool from the rest."""
    if not os.environ.get("SPIKE_TRACE"):
        return
    import pyarrow as pa

    print(
        f"TRACE {what} chunk={nbytes // MIB}MiB anon={_anon() // MIB}MiB"
        f" arrow={pa.total_allocated_bytes() // MIB}MiB"
        f" pool={pa.default_memory_pool().backend_name}",
        file=sys.stderr,
        flush=True,
    )


class MergeConflict(Exception):
    """The table moved under the merge; a retry plans again."""


class _NoCommit(Exception):
    """--no-commit: everything up to the commit, then the written files go."""


def _delete_written(table: Any, written: list[Any]) -> None:
    """Best effort: what a failed attempt wrote is unreachable from any snapshot."""
    for data_file in written:
        try:
            table.io.delete(data_file.file_path)
        except Exception as exc:  # noqa: BLE001 - report and go on
            print(f"could not delete {data_file.file_path}: {exc}", file=sys.stderr)


def _gates(table: Any) -> None:
    """The design's step 0; raises on a table the merge must not touch."""
    from pyiceberg.manifest import DataFileContent, ManifestContent, ManifestEntryStatus

    from dlt_worker.iceberg_merge_guard import unapplied_delete

    snapshot = table.current_snapshot()
    if snapshot is None:
        return
    manifests = list(snapshot.manifests(table.io))
    deletes = [m for m in manifests if m.content != ManifestContent.DATA]
    if deletes:
        reason = unapplied_delete(table, deletes)
        if reason:
            raise RuntimeError(f"gate: iceberg_merge_guard: {reason}")
    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(io=table.io, discard_deleted=True):
            if entry.data_file.content == DataFileContent.EQUALITY_DELETES:
                raise RuntimeError("gate: equality deletes")
            # iceberg-maintenance unrewritable_manifest_reason, for data manifests.
            if manifest.content == ManifestContent.DATA and (
                not isinstance(entry.status, ManifestEntryStatus)
                or entry.sequence_number is None
            ):
                raise RuntimeError(
                    f"gate: manifest PyIceberg cannot rewrite: {manifest.manifest_path}"
                )


def _without_inner_retry(table: Any) -> None:
    """As iceberg-maintenance: offer the commit once, rebase never."""
    from pyiceberg.table import TableProperties

    table.metadata = table.metadata.model_copy(
        update={
            "properties": {
                **table.metadata.properties,
                TableProperties.COMMIT_NUM_RETRIES: "0",
            }
        }
    )


def _bounds(task: Any, field_id: int, key_type: Any) -> tuple[Any, Any]:
    from pyiceberg.conversions import from_bytes

    lo = (task.file.lower_bounds or {}).get(field_id)
    hi = (task.file.upper_bounds or {}).get(field_id)
    return (
        from_bytes(key_type, lo) if lo is not None else None,
        from_bytes(key_type, hi) if hi is not None else None,
    )


def _bound_reader(batch_rows: int) -> None:
    """Make PyIceberg's file reader stream a file instead of decoding it ahead.

    ``_task_to_record_batches`` opens each data file with ``pre_buffer=True``
    (the whole row group's compressed bytes cached until it is done) and scans
    it with the dataset defaults, which decode up to 16 batches of 131,072
    rows ahead of the consumer: a compacted file of one 1M-row row group is
    then in memory whole, decoded, while it is being rewritten. Both are
    module-level lookups in pyiceberg.io.pyarrow, so they are swapped there,
    for this process only, rather than copying the reader.
    """
    import pyarrow.dataset as pads
    import pyiceberg.io.pyarrow as pio

    original_format = pio._get_file_format

    def file_format(file_format: Any, **kwargs: Any) -> Any:
        kwargs["pre_buffer"] = False
        return original_format(file_format, **kwargs)

    class Scanner:
        @staticmethod
        def from_fragment(**kwargs: Any) -> Any:
            return pads.Scanner.from_fragment(
                **kwargs,
                batch_size=batch_rows,
                batch_readahead=0,
                fragment_readahead=0,
                use_threads=False,
            )

    class Dataset:
        def __getattr__(self, name: str) -> Any:
            return Scanner if name == "Scanner" else getattr(pads, name)

    pio._get_file_format = file_format  # ty: ignore[invalid-assignment]
    pio.ds = Dataset()  # ty: ignore[invalid-assignment]


def _stream_file(
    table: Any, task: Any, projected: Any, deleted: Any, batch_rows: int
) -> Any:
    """One data file as batches of batch_rows, positions in ``deleted`` dropped.

    What ``ArrowScan`` does per file (projection by field id, missing columns
    filled, timestamps as the table has them) through PyIceberg's own helpers,
    but read with ``ParquetFile.iter_batches``, which decodes a row group page
    by page. The dataset scanner PyIceberg uses decodes a whole row group
    before it yields the first batch of it, and a compacted file is one row
    group of ~1M rows: ~150 MiB of Arrow held while the file is rewritten.

    ``deleted`` is a sorted, unique int64 array of file positions.
    """
    import numpy as np
    import pyarrow.parquet as pq
    from pyiceberg.io.pyarrow import (
        _get_column_projection_values,
        _to_requested_schema,
        prune_columns,
        pyarrow_to_schema,
    )
    from pyiceberg.types import ListType, MapType

    metadata = table.metadata
    field_ids = {
        i
        for i in projected.field_ids
        if not isinstance(projected.find_type(i), (MapType, ListType))
    }
    with table.io.new_input(task.file.file_path).open() as fin:
        parquet = pq.ParquetFile(fin, pre_buffer=False, buffer_size=MIB)
        file_schema = pyarrow_to_schema(
            parquet.schema_arrow,
            metadata.name_mapping(),
            downcast_ns_timestamp_to_us=metadata.format_version <= 2,
            format_version=metadata.format_version,
        )
        missing = _get_column_projection_values(
            task.file,
            projected,
            metadata.schema(),
            metadata.specs().get(task.file.spec_id),
            file_schema.field_ids,
        )
        file_projected = prune_columns(file_schema, field_ids, select_full_types=False)
        start = 0
        for batch in parquet.iter_batches(
            batch_size=batch_rows,
            columns=[c.name for c in file_projected.columns],
            use_threads=False,
        ):
            n = batch.num_rows
            if len(deleted):
                lo, hi = np.searchsorted(deleted, [start, start + n])
                if hi > lo:
                    keep = np.ones(n, dtype=np.bool_)
                    keep[deleted[lo:hi] - start] = False
                    batch = batch.filter(keep)
            start += n
            if batch.num_rows:
                yield _to_requested_schema(
                    projected,
                    file_projected,
                    batch,
                    downcast_ns_timestamp_to_us=metadata.format_version <= 2,
                    projected_missing_fields=missing,
                    allow_timestamp_tz_mismatch=True,
                )
        if start != task.file.record_count:
            raise RuntimeError(
                f"read {start} rows of a {task.file.record_count}-row file"
            )


def merge(args: argparse.Namespace) -> None:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyiceberg.exceptions import CommitStateUnknownException
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import (
        ArrowScan,
        _dataframe_to_data_files,
        _read_all_delete_files,
        schema_to_pyarrow,
    )

    if args.reader == "bounded":
        _bound_reader(args.read_batch_rows)
    phases = Phases()
    phases.start()
    cpu_start = _stat("cpu.stat", "usage_usec")
    wall_start = time.monotonic()

    ballast = b""
    if args.entry_mib:
        # Touched pages, so they count as anon like the worker child's own.
        need = args.entry_mib * MIB - _anon()
        ballast = b"\x01" * max(need, 0)
    _release()
    phases.phase("open")

    catalog = _catalog()
    table = catalog.load_table(args.table)
    base = table.current_snapshot()
    base_id = base.snapshot_id if base else None
    marker = f"spike-{uuid.uuid4().hex[:12]}:{args.table}"
    _gates(table)
    tasks = list(table.scan().plan_files())
    schema = table.schema()
    key_field = schema.find_field(KEY)
    target = schema_to_pyarrow(schema)

    # 2. key index
    phases.phase("index")
    package = WORK / args.changes
    # Batch by batch, single-threaded: read_table's prefetch and
    # pc.count_distinct's hash table cost ~600 MiB for 3M int64 keys, 25 times
    # the keys themselves (measured). A sort finds duplicates in one copy.
    key_reader = pq.ParquetFile(package, pre_buffer=False)
    keys_np = np.concatenate(
        [
            b.column(0).to_numpy()
            for b in key_reader.iter_batches(columns=[KEY], use_threads=False)
        ]
    )
    key_bytes = keys_np.nbytes
    ordered = np.sort(keys_np)
    if len(ordered) > 1 and bool((ordered[1:] == ordered[:-1]).any()):
        raise RuntimeError("terminal: a key appears twice in the package")
    del ordered
    limit = _limit()
    budget = None
    if limit:
        # anon, not memory.current: page cache counts there, and is reclaimable.
        free = limit - _anon() - args.reserve_mib * MIB
        budget = max(free, 1) / args.join_overhead
    k = args.partitions or (max(1, math.ceil(key_bytes / budget)) if budget else 1)

    _trace("index", key_bytes)
    # 3. probe, one pass per partition
    masks: dict[str, Any] = {}
    files_probed = 0
    matched = 0
    key_projection = schema.select(KEY)
    no_deletes = np.array([], dtype=np.int64)
    for p in range(k):
        phases.phase("probe")
        part_np = np.sort(keys_np[keys_np % k == p]) if k > 1 else np.sort(keys_np)
        index = (
            pa.table({KEY: pa.array(part_np, type=target.field(KEY).type)})
            if args.probe == "join"
            else None
        )
        for task in tasks:
            lo, hi = _bounds(task, key_field.field_id, key_field.field_type)
            if lo is not None and hi is not None:
                i = np.searchsorted(part_np, lo)
                if i >= len(part_np) or part_np[i] > hi:
                    continue
            files_probed += 1
            position = 0
            mask = masks.get(task.file.file_path)
            if args.reader == "stream":
                batches = _stream_file(
                    table, task, key_projection, no_deletes, args.read_batch_rows
                )
            else:
                scan = ArrowScan(table.metadata, table.io, key_projection, AlwaysTrue())
                batches = scan._record_batches_from_scan_tasks_and_deletes([task], {})
            for batch in batches:
                n = batch.num_rows
                if args.probe == "join":
                    # The design's: an Arrow hash join, any key shape.
                    probe = pa.table(
                        {
                            KEY: batch.column(0),
                            "_pos": pa.array(np.arange(position, position + n)),
                        }
                    )
                    joined = probe.join(index, keys=KEY, join_type="inner")
                    hits = joined.column("_pos").to_numpy()
                else:
                    # One integer key: binary search in the sorted partition.
                    file_keys = batch.column(0).to_numpy()
                    at = np.searchsorted(part_np, file_keys)
                    at[at == len(part_np)] = 0
                    hits = np.flatnonzero(part_np[at] == file_keys) + position
                if len(hits):
                    if mask is None:
                        mask = np.zeros(task.file.record_count, dtype=np.bool_)
                        masks[task.file.file_path] = mask
                    mask[hits] = True
                position += n
            if position != task.file.record_count:
                raise RuntimeError(
                    f"probe read {position} rows of a {task.file.record_count}-row file"
                )
        del index, part_np
        _release()
    del keys_np
    matched = int(sum(int(m.sum()) for m in masks.values()))

    # 4. rewrite, once
    phases.phase("rewrite")
    _trace("rewrite", 0)
    write_uuid = uuid.uuid4()
    counter = itertools.count(0)
    written: list[Any] = []
    replaced: list[Any] = []
    buf: list[Any] = []
    buf_rows = 0
    rows_rewritten = 0
    with_deletes = 0
    existing_deleted = 0
    rows_package = 0

    def flush() -> None:
        nonlocal buf, buf_rows
        if not buf:
            return
        chunk = pa.Table.from_batches(buf, schema=target)
        buf = []
        buf_rows = 0
        _trace("flush", chunk.nbytes)
        written.extend(
            _dataframe_to_data_files(
                table_metadata=table.metadata,
                df=chunk,
                io=table.io,
                write_uuid=write_uuid,
                counter=counter,
            )
        )
        del chunk
        _trace("written", 0)
        _release(collect=False)
        _trace("released", 0)

    def add(batch: Any) -> None:
        nonlocal buf_rows
        offset = 0
        while offset < batch.num_rows:
            piece = batch.slice(offset, args.chunk_rows - buf_rows)
            offset += piece.num_rows
            buf.append(piece)
            buf_rows += piece.num_rows
            if buf_rows >= args.chunk_rows:
                flush()

    try:
        full = ArrowScan(table.metadata, table.io, schema, AlwaysTrue())
        for task in tasks:
            mask = masks.get(task.file.file_path)
            if mask is None:
                continue
            _trace("file", 0)
            positions = _read_all_delete_files(table.io, [task])
            if task.delete_files:
                with_deletes += 1
                existing_deleted += sum(
                    len(a) for a in positions.get(task.file.file_path, [])
                )
            positions.setdefault(task.file.file_path, []).append(
                pa.chunked_array([pa.array(np.flatnonzero(mask), type=pa.int64())])
            )
            if args.reader == "stream":
                deleted = np.unique(
                    np.concatenate(
                        [
                            c.to_numpy()
                            for arr in positions[task.file.file_path]
                            for c in arr.chunks
                        ]
                    )
                )
                batches = _stream_file(
                    table, task, schema, deleted, args.read_batch_rows
                )
            else:
                batches = full._record_batches_from_scan_tasks_and_deletes(
                    [task], positions
                )
            for batch in batches:
                rows_rewritten += batch.num_rows
                add(batch.cast(target))
            replaced.append(task.file)
            del positions
            masks.pop(task.file.file_path)

        # 5. the package's rows (upsert: all of them)
        phases.phase("package")
        parquet = pq.ParquetFile(package, pre_buffer=False)
        for batch in parquet.iter_batches(
            batch_size=args.chunk_rows, columns=list(COLUMNS), use_threads=False
        ):
            rows_package += batch.num_rows
            add(batch.cast(target))
        flush()

        if args.no_commit:
            # A measuring run: the files go, the table stays as it was.
            raise _NoCommit
        # 7. one commit, on a freshly loaded table
        phases.phase("commit")
        fresh = catalog.load_table(args.table)
        head = fresh.current_snapshot()
        if (head.snapshot_id if head else None) != base_id:
            raise MergeConflict(f"table moved from {base_id} while merging")
        _without_inner_retry(fresh)
        txn = fresh.transaction()
        with txn.update_snapshot(
            snapshot_properties={MARKER: marker}
        ).overwrite() as ow:
            for data_file in replaced:
                ow.delete_data_file(data_file)
            for data_file in written:
                ow.append_data_file(data_file)
        txn.commit_transaction()
    except _NoCommit:
        _delete_written(table, written)
    except CommitStateUnknownException:
        # The commit may have landed: its files may be the table's now.
        raise
    except BaseException:
        _delete_written(table, written)
        raise

    phases.stop()
    del ballast
    entry = phases.entry
    peaks = phases.peaks
    out = {
        "table": args.table,
        "changes": rows_package,
        "matched": matched,
        "partitions": k,
        "key_bytes": key_bytes,
        "budget_bytes": round(budget) if budget else None,
        "files_before": len(tasks),
        "files_probed": files_probed,
        "files_rewritten": len(replaced),
        "rows_rewritten": rows_rewritten,
        "rewritten_with_deletes": with_deletes,
        "existing_deleted_positions": existing_deleted,
        "files_written": len(written),
        "bytes_written": sum(f.file_size_in_bytes for f in written),
        "bytes_unreachable": sum(f.file_size_in_bytes for f in replaced),
        "chunk_rows": args.chunk_rows,
        "reader": args.reader,
        "probe": args.probe,
        "read_batch_rows": args.read_batch_rows if args.reader != "pyiceberg" else None,
        "seconds": round(time.monotonic() - wall_start, 1),
        "cpu_seconds": round((_stat("cpu.stat", "usage_usec") - cpu_start) / 1e6, 1),
        "phase_seconds": {k_: round(v, 1) for k_, v in phases.seconds.items()},
        "entry_mib": round(entry.get("open", 0) / MIB),
        "peak_mib": {k_: round(v / MIB) for k_, v in peaks.items()},
        # What the design budgets with, measured: memory above the merge's own
        # entry level while it rewrites, and the probe's peak per key byte.
        "rewrite_reserve_mib": round(
            (
                max(peaks.get("rewrite", 0), peaks.get("package", 0))
                - entry.get("rewrite", 0)
            )
            / MIB
        ),
        "join_overhead": round(
            (peaks.get("probe", 0) - entry.get("index", 0)) / max(key_bytes, 1), 1
        ),
        "cgroup_peak_mib": round(_read_int("memory.peak") / MIB),
        "limit_mib": round(limit / MIB) if limit else None,
        "oom_kills": _stat("memory.events", "oom_kill"),
        "marker": marker,
        "committed": not args.no_commit,
    }
    print(f"SPIKE {json.dumps(out)}", flush=True)


def main() -> None:
    import faulthandler
    import signal

    # `docker kill -s USR1 <container>` prints where a slow run is.
    faulthandler.register(signal.SIGUSR1)
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("changes")
    c.add_argument("table")
    c.add_argument("--n", type=int, required=True)
    c.add_argument("--where", default="")
    c.add_argument("--new", type=int, default=0)
    c.add_argument("--reinsert", type=int, default=0)
    c.add_argument("--deleted", default="deleted.parquet")
    c.add_argument("--seed", type=int, default=1)
    c.add_argument("--out", required=True)

    d = sub.add_parser("delete")
    d.add_argument("table")
    d.add_argument("--where", action="append", required=True)
    d.add_argument("--save", default="")

    s = sub.add_parser("checksum")
    s.add_argument("table")
    s.add_argument("--changes", default="")

    v = sub.add_parser("verify")
    v.add_argument("table")
    v.add_argument("--expect", required=True)
    v.add_argument("--deleted", default="")
    v.add_argument("--changes", default="")

    m = sub.add_parser("merge")
    m.add_argument("table")
    m.add_argument("--changes", required=True)
    m.add_argument("--partitions", type=int, default=0)
    m.add_argument("--chunk-rows", type=int, default=200_000)
    m.add_argument("--entry-mib", type=int, default=0)
    m.add_argument("--reserve-mib", type=int, default=200)
    m.add_argument("--join-overhead", type=float, default=3.0)
    m.add_argument("--no-commit", action="store_true")
    m.add_argument("--probe", choices=["join", "sorted"], default="sorted")
    m.add_argument(
        "--reader", choices=["pyiceberg", "bounded", "stream"], default="stream"
    )
    m.add_argument("--read-batch-rows", type=int, default=65_536)

    i = sub.add_parser("inspect")
    i.add_argument("table")
    i.add_argument("--verbose", action="store_true")

    args = parser.parse_args()
    {
        "changes": changes,
        "delete": delete,
        "checksum": checksum,
        "verify": verify,
        "merge": merge,
        "inspect": inspect,
    }[args.cmd](args)


if __name__ == "__main__":
    main()
