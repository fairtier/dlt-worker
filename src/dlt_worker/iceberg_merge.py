"""A merge into an Iceberg table that fits the worker, whatever the table's size.

dlt's own Iceberg merge (``merge_iceberg_table``) reads the whole load package
into memory and calls PyIceberg's ``upsert`` once per 1,000 rows, each a
copy-on-write commit that rewrites every data file holding one of its rows. On a
10M-row table an initial merge was OOM-killed, and 100k changed rows took 80
minutes and rewrote the table 99 times (56 GB). This replaces it, per table
chain (a root table and the nested tables under it) per load package, with two
phases and one commit per table. The design and the measurements behind every
number here are in the FairTier platform repo, ``docs/plans/merge-at-real-size.md``;
the bench is ``scripts/pg-merge-bench`` (README, "The merge").

For each table of the chain, root first:

0. **Gates**, terminal: every delete PyIceberg must apply is paired with its data
   file (``iceberg_merge_guard``), no equality deletes, no data manifest
   PyIceberg mis-decodes (the commit rewrites the manifests that hold a replaced
   file; iceberg-maintenance's ``unrewritable_manifest_reason``).
1. **Replay.** Each commit carries the snapshot property ``dlt-worker.load =
   <load_id>:<table>``. A table whose ancestry has it was merged by an earlier
   attempt of this package and is skipped.
2. **Key index.** Only the key columns of the package, batch by batch, encoded
   into one sortable value per row (``KeyCodec``). Over the memory budget
   (cgroup anon, not ``memory.current``) the keys are split into K key *ranges*,
   one pass each, so that a pass only probes the files whose key bounds overlap
   its range. A key twice in the package is terminal.
3. **Probe.** Per candidate file, only the key columns, read with no deletes
   applied (the row index is the file position), looked up in the sorted
   partition; positions an existing delete already removes are skipped. The
   result is a drop mask per file, one byte per row.
4. **Rewrite.** Every file with a match is streamed page by page, its existing
   position deletes and the matched positions dropped, into ONE new file. Never
   with an empty delete map: DuckDB's DELETE/UPDATE/MERGE leave position deletes,
   and a rewrite that ignores them brings their rows back.
5. **Package rows**, streamed: upsert writes all but the hard-deleted; insert-only
   only the rows whose key the table does not have.
6. **Credentials** are refreshed at file boundaries once the table has been held
   for ``credential_refresh`` seconds; a moved table is a conflict.
7. **Commit**, one overwrite per table, on a freshly loaded table that must still
   be at the snapshot the merge was planned on, PyIceberg's inner retry off.
   A lost race deletes what this attempt wrote and is transient; an unknown
   outcome looks for the marker and keeps the files; an unreachable catalog is
   retried with backoff.

Nested tables (``orders__items``) follow dlt's SQL upsert: every row whose
``_dlt_root_id`` is a root of the package is deleted, and the package's rows are
appended, so a list that shrank or became empty loses its old entries. The root
commits first, then each nested table, with no transaction across them: a reader
can briefly see new parents with old children. A retry skips the tables whose
marker landed. ``insert-only`` deletes nothing, as dlt.

``hard_delete``: a root row flagged by the hint is deleted with its children and
not written (upsert only).

The private PyIceberg helpers used here (``_read_all_delete_files``,
``_to_requested_schema``, ``_get_column_projection_values``, ``prune_columns``,
``pyarrow_to_schema``, ``ParquetFormatWriter``, ``_dataframe_to_data_files``) are
why ``pyiceberg`` is pinned exactly. Re-run the tests and the bench on any bump.
"""

from __future__ import annotations

import decimal
import itertools
import logging
import math
import os
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)

from dlt_worker import telemetry
from dlt_worker.memory import release_memory

logger = logging.getLogger(__name__)

MIB = 1024 * 1024

# The snapshot property every merge commit carries: "<load_id>:<table>".
MARKER = "dlt-worker.load"

# Rows per written chunk (one Parquet row group). The spike's 200k-row chunks
# peaked at 592-603 MiB of the 640Mi limit, 100k-row ones at 499-564.
CHUNK_ROWS = 100_000
# ... and at most this many bytes of Arrow, for wide rows.
CHUNK_BYTES = 32 * MIB
# Batches read from a data file, by rows and by estimated decoded bytes.
READ_ROWS = 65_536
READ_BYTES = 16 * MIB
# A package's rows roll into a new file at this many bytes of Arrow: what
# iceberg-maintenance compacts into (its rewrite_chunk_bytes), ~1M rows of a
# narrow table. Larger files make a merge of recent rows rewrite more.
PACKAGE_FILE_BYTES = 128 * MIB

# The key index budget, measured (plan, "Spike results"): what the rewrite
# holds above its entry (127-232 MiB measured), the probe's fixed cost
# whatever the key count (25-65 MiB: reading a file's key column), and the
# index's own cost per key byte (sorted keys ~2x, ~3.5x once while built).
REWRITE_RESERVE = 240 * MIB
PROBE_FIXED = 65 * MIB
INDEX_OVERHEAD = 3.5
# No pass smaller than this: below it, passes only multiply the reads.
MIN_PASS_BYTES = 4 * MIB
# Without a cgroup memory limit (a laptop, a test): the key bytes per pass.
NO_CGROUP_BUDGET_ENV = "MERGE_KEY_BUDGET_MIB"
NO_CGROUP_BUDGET_MIB = 64

# Commit attempts against a catalog that does not answer, and the first wait.
COMMIT_ATTEMPTS = 4
COMMIT_BACKOFF_SECONDS = 2.0

CGROUP = Path("/sys/fs/cgroup")


class MergeConflict(DestinationTransientException):
    """The table moved under the merge, or the commit was refused: retried."""


class MergeRefused(DestinationTerminalException):
    """The merge cannot be done as asked; a retry would fail the same way."""


# --- memory -------------------------------------------------------------------


def _cgroup_limit() -> int | None:
    try:
        raw = (CGROUP / "memory.max").read_text().strip()
    except OSError:
        return None
    if raw == "max":
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _anon() -> int:
    """The cgroup's anonymous memory: what the OOM killer counts. Not
    ``memory.current``, which includes page cache the kernel reclaims."""
    try:
        for line in (CGROUP / "memory.stat").read_text().splitlines():
            name, _, value = line.partition(" ")
            if name == "anon":
                return int(value)
    except (OSError, ValueError):
        pass
    return 0


def _mem() -> str:
    return f"anon={_anon() // MIB}MB rss={telemetry.rss_bytes() // MIB}MB"


def key_budget() -> int:
    """Key bytes one probe pass may hold, from what the cgroup has left."""
    limit = _cgroup_limit()
    if limit is None:
        try:
            mib = int(os.environ.get(NO_CGROUP_BUDGET_ENV, NO_CGROUP_BUDGET_MIB))
        except ValueError:
            mib = NO_CGROUP_BUDGET_MIB
        return max(mib * MIB, 1)
    free = limit - _anon() - REWRITE_RESERVE - PROBE_FIXED
    return max(int(free / INDEX_OVERHEAD), MIN_PASS_BYTES)


def _release(collect: bool = False) -> None:
    """The Arrow pool and glibc's arenas; ``gc.collect()`` only per file (0.2 s
    a call on a process holding a table's metadata: 18 s of a 98 s rewrite)."""
    if collect:
        release_memory()
        return
    import ctypes

    import pyarrow as pa

    pa.default_memory_pool().release_unused()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except (OSError, AttributeError):
        pass


# --- key encoding -------------------------------------------------------------


class UnsupportedKey(MergeRefused):
    """A key column of a type the merge cannot compare."""


@dataclass
class _Column:
    kind: str  # "int", "uint", "float", "bool", "decimal", "bytes", "fixed"
    width: int  # encoded bytes, null marker excluded


class KeyCodec:
    """One sortable value per key tuple: exact, order-preserving, fixed width.

    A single integer-like column is kept as int64 (the common case: a numeric
    primary key, and the only one whose file bounds prune the probe). Anything
    else becomes ``S<width>`` bytes: per column a null marker and a big-endian
    payload whose byte order is the value order (sign bit flipped for signed
    numbers, IEEE order for floats); strings and binaries are padded to the
    longest value of the package and followed by their real length, so a value
    the package cannot hold (longer than every package value) never equals one
    it does. Two different tuples never encode the same, so a hit needs no
    second check.
    """

    def __init__(self, types: Sequence[Any], widths: Sequence[int] | None = None):
        import pyarrow as pa

        self.types = list(types)
        self.columns: list[_Column] = []
        for i, t in enumerate(self.types):
            w = (widths[i] if widths else 0) or 0
            if pa.types.is_boolean(t):
                self.columns.append(_Column("bool", 1))
            elif pa.types.is_unsigned_integer(t):
                self.columns.append(_Column("uint", 8))
            elif (
                pa.types.is_signed_integer(t)
                or pa.types.is_date(t)
                or pa.types.is_timestamp(t)
                or pa.types.is_time(t)
                or pa.types.is_duration(t)
            ):
                self.columns.append(_Column("int", 8))
            elif pa.types.is_floating(t):
                self.columns.append(_Column("float", 8))
            elif pa.types.is_decimal128(t):
                self.columns.append(_Column("decimal", 16))
            elif pa.types.is_fixed_size_binary(t):
                self.columns.append(_Column("fixed", t.byte_width))
            elif (
                pa.types.is_string(t)
                or pa.types.is_large_string(t)
                or pa.types.is_binary(t)
                or pa.types.is_large_binary(t)
                or pa.types.is_string_view(t)
                or pa.types.is_binary_view(t)
            ):
                self.columns.append(_Column("bytes", w + 4))
            else:
                raise UnsupportedKey(f"a key column of type {t} cannot be merged on")
        self.fast = len(self.columns) == 1 and self.columns[0].kind == "int"
        self.width = sum(1 + c.width for c in self.columns)

    @property
    def needs_widths(self) -> bool:
        return any(c.kind == "bytes" for c in self.columns)

    @property
    def dtype(self) -> Any:
        import numpy as np

        return np.dtype(np.int64) if self.fast else np.dtype(f"S{self.width}")

    @property
    def item_bytes(self) -> int:
        return 8 if self.fast else self.width

    @property
    def batch_rows(self) -> int:
        """Rows per batch to encode: an encoded batch is copied ~3 times
        (payload, matrix, lookup), so wide keys (one long string in the
        package widens every row) get fewer rows."""
        return max(16, min(READ_ROWS, READ_BYTES // (3 * self.item_bytes)))

    @staticmethod
    def byte_lengths(array: Any) -> int:
        """The longest value of a string or binary array, in bytes."""
        import numpy as np
        import pyarrow as pa

        if len(array) == 0 or array.null_count == len(array):
            return 0
        b = array.cast(pa.large_binary())
        offsets = np.frombuffer(
            b.buffers()[1], dtype=np.int64, count=b.offset + len(b) + 1
        )
        return int(np.diff(offsets[b.offset :]).max())

    def encode(self, arrays: Sequence[Any]) -> tuple[Any, Any]:
        """(encoded values, valid) for one batch: a row with a null key column
        is not valid, and never matches."""
        import numpy as np
        import pyarrow as pa

        n = len(arrays[0]) if arrays else 0
        valid = np.ones(n, dtype=np.bool_)
        if n == 0:
            return np.array([], dtype=self.dtype), valid
        for a in arrays:
            if a.null_count:
                valid &= np.asarray(a.is_valid().to_numpy(zero_copy_only=False))
        if self.fast:
            a = _as_integers(arrays[0])
            ints = a.cast(pa.int64()) if a.type != pa.int64() else a
            values = ints.fill_null(0).to_numpy(zero_copy_only=False)
            return values.astype(np.int64, copy=False), valid
        parts = []
        for col, a in zip(self.columns, arrays, strict=True):
            marker = valid_col = np.asarray(
                a.is_valid().to_numpy(zero_copy_only=False), dtype=np.uint8
            )
            parts.append(marker.reshape(n, 1))
            payload = self._payload(col, a, n)
            payload[valid_col == 0] = 0
            parts.append(payload)
        matrix = np.ascontiguousarray(np.hstack(parts))
        return matrix.view(f"S{self.width}").reshape(n), valid

    def _payload(self, col: _Column, a: Any, n: int) -> Any:
        import numpy as np
        import pyarrow as pa

        if col.kind == "bool":
            values = a.fill_null(False).to_numpy(zero_copy_only=False)
            return values.astype(np.uint8).reshape(n, 1)
        if col.kind in ("int", "uint"):
            target = pa.int64() if col.kind == "int" else pa.uint64()
            values = (
                _as_integers(a).cast(target).fill_null(0).to_numpy(zero_copy_only=False)
            )
            u = values.astype(np.int64 if col.kind == "int" else np.uint64).view(
                np.uint64
            )
            if col.kind == "int":
                u = u ^ np.uint64(1 << 63)
            return u.astype(">u8").view(np.uint8).reshape(n, 8)
        if col.kind == "float":
            values = a.cast(pa.float64()).fill_null(0.0).to_numpy(zero_copy_only=False)
            values = values + 0.0  # -0.0 == 0.0
            bits = values.view(np.uint64)
            negative = (bits >> np.uint64(63)).astype(np.bool_)
            bits = np.where(negative, ~bits, bits | np.uint64(1 << 63))
            return bits.astype(">u8").view(np.uint8).reshape(n, 8)
        if col.kind == "decimal":
            if a.null_count:
                a = a.fill_null(pa.scalar(decimal.Decimal(0)).cast(a.type))
            buf = a.buffers()[1]
            words = np.frombuffer(buf, dtype="<u8", count=2 * (a.offset + n))
            words = words[2 * a.offset :].reshape(n, 2)
            high = words[:, 1] ^ np.uint64(1 << 63)
            out = np.empty((n, 16), dtype=np.uint8)
            out[:, :8] = high.astype(">u8").view(np.uint8).reshape(n, 8)
            out[:, 8:] = words[:, 0].astype(">u8").view(np.uint8).reshape(n, 8)
            return out
        if col.kind == "fixed":
            width = col.width
            a = (
                a.fill_null(pa.scalar(b"\0" * width, type=a.type))
                if a.null_count
                else a
            )
            buf = a.buffers()[1]
            raw = np.frombuffer(buf, dtype=np.uint8, count=width * (a.offset + n))
            return raw[width * a.offset :].reshape(n, width).copy()
        # bytes: zero-padded to the package's longest value, then the length.
        width = col.width - 4
        b = a.cast(pa.large_binary())
        if b.null_count:
            b = b.fill_null(b"")
        offsets = np.frombuffer(b.buffers()[1], dtype=np.int64, count=b.offset + n + 1)
        offsets = offsets[b.offset :]
        data = b.buffers()[2]
        flat = (
            np.frombuffer(data, dtype=np.uint8)
            if data is not None
            else np.zeros(0, dtype=np.uint8)
        )
        lengths = np.diff(offsets)
        out = np.zeros((n, col.width), dtype=np.uint8)
        take = np.minimum(lengths, width)
        # One byte position at a time: O(n) temporaries, where a flat index of
        # every byte costs ~30 times the encoded size.
        starts = offsets[:-1]
        for j in range(int(take.max()) if n else 0):
            rows = np.flatnonzero(take > j)
            out[rows, j] = flat[starts[rows] + j]
        out[:, width:] = lengths.astype(">u4").view(np.uint8).reshape(n, 4)
        return out


def _as_integers(a: Any) -> Any:
    """Dates, times, timestamps and durations as their integer storage: Arrow
    casts date32 and time32 to no integer wider than their own."""
    import pyarrow as pa

    if pa.types.is_temporal(a.type):
        return a.view(pa.int32() if a.type.bit_width == 32 else pa.int64())
    return a


# --- the package ----------------------------------------------------------------


@dataclass
class _Package:
    """One table's files in the load package, read the same way every pass."""

    paths: list[str]

    def schema(self) -> Any:
        import pyarrow as pa
        import pyarrow.parquet as pq

        schemas = [pq.read_schema(p) for p in self.paths]
        return pa.unify_schemas(schemas) if len(schemas) > 1 else schemas[0]

    def rows(self) -> int:
        import pyarrow.parquet as pq

        return sum(pq.ParquetFile(p).metadata.num_rows for p in self.paths)

    def batches(
        self, columns: list[str] | None = None, rows: int = READ_ROWS
    ) -> Iterator[Any]:
        """The package's rows in file order, without pre-buffering or threads
        (the parquet defaults cache a whole file's column chunks). Every batch
        has ``columns`` (default: all of the package's) as the files unify
        them: a column one file lacks is null there."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        unified = self.schema()
        names = columns if columns is not None else unified.names
        wanted_schema = pa.schema(
            [
                unified.field(c) if c in unified.names else pa.field(c, pa.null())
                for c in names
            ]
        )
        for path in self.paths:
            parquet = pq.ParquetFile(path, pre_buffer=False, buffer_size=MIB)
            have = set(parquet.schema_arrow.names)
            wanted = [c for c in names if c in have]
            batch_rows = _batch_rows(parquet.metadata, rows, READ_BYTES)
            for batch in parquet.iter_batches(
                batch_size=batch_rows, columns=wanted, use_threads=False
            ):
                arrays = []
                for f in wanted_schema:
                    if f.name in have:
                        a = batch.column(f.name)
                        arrays.append(a if a.type == f.type else a.cast(f.type))
                    else:
                        arrays.append(pa.nulls(batch.num_rows, f.type))
                yield pa.RecordBatch.from_arrays(arrays, schema=wanted_schema)


def _batch_rows(metadata: Any, rows: int, max_bytes: int) -> int:
    """Rows per batch so that a decoded batch stays near ``max_bytes``."""
    if metadata.num_rows == 0:
        return rows
    total = sum(
        metadata.row_group(i).total_byte_size for i in range(metadata.num_row_groups)
    )
    per_row = max(total / metadata.num_rows, 1)
    return int(max(1024, min(rows, max_bytes // per_row)))


# --- the key index -----------------------------------------------------------------


@dataclass
class _Partition:
    keys: Any  # sorted, unique (when checked)
    positions: Any | None  # package row of each key, when asked for
    lo: Any | None
    hi: Any | None


class KeyIndex:
    """The package's keys in K key ranges, built one range at a time.

    ``columns`` are read from the package; ``types`` are the table's Arrow types
    of the probed columns, which both sides are cast to before encoding. With
    ``positions`` each key keeps its package row, for insert-only.
    """

    def __init__(
        self,
        package: _Package,
        columns: list[str],
        types: list[Any],
        *,
        positions: bool = False,
        unique: bool = False,
        what: str = "key",
        budget: int | None = None,
    ) -> None:
        import numpy as np

        self.package = package
        self.columns = columns
        self.types = types
        self.with_positions = positions
        self.unique = unique
        self.what = what
        # Pass A: how many keys, and how wide the strings are.
        widths = [0] * len(columns)
        codec = KeyCodec(types, widths)
        self.count = 0
        for batch in package.batches(columns):
            arrays = self._arrays(batch)
            if codec.needs_widths:
                for i, (c, a) in enumerate(zip(codec.columns, arrays, strict=True)):
                    if c.kind == "bytes":
                        widths[i] = max(widths[i], KeyCodec.byte_lengths(a))
            self.count += batch.num_rows
        self.codec = KeyCodec(types, widths)
        per_key = self.codec.item_bytes + (4 if positions else 0)
        self.key_bytes = self.count * per_key
        self.budget = budget if budget is not None else key_budget()
        self.k = max(1, math.ceil(self.key_bytes / max(self.budget, 1)))
        self.bounds: list[Any] = []
        if self.k > 1:
            self.bounds = self._range_bounds(np)
            self.k = len(self.bounds) + 1

    def _arrays(self, batch: Any) -> list[Any]:
        out = []
        for name, t in zip(self.columns, self.types, strict=True):
            a = batch.column(name)
            if a.type != t:
                try:
                    a = a.cast(t)
                except Exception as exc:
                    raise MergeRefused(
                        f"the {self.what} column {name} ({a.type}) cannot be compared"
                        f" with the table's ({t}): {exc}"
                    ) from exc
            out.append(a)
        return out

    def _range_bounds(self, np: Any) -> list[Any]:
        """K-1 boundaries at the quantiles of a sample of the keys.

        Key ranges, not ``key % K``: a range of keys overlaps few files' key
        bounds, so most files are skipped in most passes, while every
        remainder class spans every file.
        """
        step = max(1, self.count // (self.k * 2000))
        samples = []
        row = 0
        for batch in self.package.batches(self.columns, self.codec.batch_rows):
            encoded, valid = self.codec.encode(self._arrays(batch))
            take = np.arange((-row) % step, batch.num_rows, step)
            take = take[valid[take]]
            samples.append(encoded[take])
            row += batch.num_rows
        sample = np.sort(np.concatenate(samples)) if samples else np.array([])
        if len(sample) == 0:
            return []
        cuts = [sample[(len(sample) * i) // self.k] for i in range(1, self.k)]
        bounds: list[Any] = []
        for cut in cuts:
            if not bounds or cut > bounds[-1]:
                bounds.append(cut)
        return bounds

    def partitions(self) -> Iterator[_Partition]:
        import numpy as np

        for p in range(self.k):
            lo = self.bounds[p - 1] if p > 0 else None
            hi = self.bounds[p] if p < len(self.bounds) else None
            keys_parts = []
            pos_parts = []
            row = 0
            for batch in self.package.batches(self.columns, self.codec.batch_rows):
                encoded, valid = self.codec.encode(self._arrays(batch))
                sel = valid
                if lo is not None:
                    sel = sel & (encoded >= lo)
                if hi is not None:
                    sel = sel & (encoded < hi)
                keys_parts.append(encoded[sel])
                if self.with_positions:
                    pos_parts.append(np.flatnonzero(sel).astype(np.int64) + row)
                row += batch.num_rows
            keys = (
                np.concatenate(keys_parts)
                if keys_parts
                else np.array([], dtype=self.codec.dtype)
            )
            del keys_parts
            positions = None
            if self.with_positions:
                positions = (
                    np.concatenate(pos_parts) if pos_parts else np.array([], np.int64)
                )
                order = np.argsort(keys, kind="stable")
                keys = keys[order]
                positions = positions[order]
                del order
            else:
                keys.sort()
            if self.unique and len(keys) > 1:
                twice = int(np.count_nonzero(keys[1:] == keys[:-1]))
                if twice:
                    raise MergeRefused(
                        f"{twice} {self.what}(s) appear more than once in the data"
                        " to merge; a merge needs every key once"
                    )
            yield _Partition(keys, positions, lo, hi)
            del keys, positions
            _release()


# --- the table ---------------------------------------------------------------------


class _Held:
    """The open table, re-opened for fresh storage credentials at file
    boundaries. Vended credentials advertise no expiry, so this is an interval
    (see iceberg_stream.DEFAULT_CREDENTIAL_REFRESH)."""

    def __init__(self, open_table: Callable[[], Any], name: str, refresh: int) -> None:
        self._open = open_table
        self.name = name
        self.refresh = refresh
        self.table = open_table()
        self.opened = time.monotonic()
        self.base = _snapshot_id(self.table)

    def checkpoint(self) -> None:
        held_for = time.monotonic() - self.opened
        if not self.refresh or held_for < self.refresh:
            return
        table = self._open()
        if _snapshot_id(table) != self.base:
            raise MergeConflict(
                f"{self.name} changed while merging (snapshot {self.base} ->"
                f" {_snapshot_id(table)}); the merge starts over"
            )
        self.table = table
        self.opened = time.monotonic()
        telemetry.iceberg_credential_refreshes.add(1, {telemetry.ATTR_TABLE: self.name})
        logger.info(
            "Iceberg merge: re-opened %s for fresh storage credentials after %.0fm",
            self.name,
            held_for / 60,
        )


def _snapshot_id(table: Any) -> int | None:
    snapshot = table.current_snapshot()
    return snapshot.snapshot_id if snapshot is not None else None


def landed(table: Any, marker: str) -> bool:
    """Whether a snapshot in the table's current ancestry carries ``marker``."""
    from pyiceberg.table.snapshots import ancestors_of

    for snapshot in ancestors_of(table.current_snapshot(), table.metadata):
        summary = snapshot.summary
        if summary is not None and summary.additional_properties.get(MARKER) == marker:
            return True
    return False


def gates(table: Any) -> None:
    """Refuse a table this merge must not rewrite (terminal)."""
    from pyiceberg.manifest import DataFileContent, ManifestContent, ManifestEntryStatus

    from dlt_worker.iceberg_merge_guard import (
        UnsafeMergeError,
        _message,
        unapplied_delete,
    )

    snapshot = table.current_snapshot()
    if snapshot is None:
        return
    manifests = list(snapshot.manifests(table.io))
    deletes = [m for m in manifests if m.content != ManifestContent.DATA]
    if deletes:
        reason = unapplied_delete(table, deletes)
        if reason:
            raise UnsafeMergeError(_message(table, reason))
    name = ".".join(table.name())
    for manifest in manifests:
        for entry in manifest.fetch_manifest_entry(io=table.io, discard_deleted=True):
            if entry.data_file.content == DataFileContent.EQUALITY_DELETES:
                raise MergeRefused(
                    f"Stopped before merging into {name}: it has equality deletes,"
                    " which this worker cannot apply."
                )
            # iceberg-maintenance's unrewritable_manifest_reason: the commit
            # rewrites every manifest that holds a replaced file.
            if manifest.content == ManifestContent.DATA and (
                not isinstance(entry.status, ManifestEntryStatus)
                or entry.sequence_number is None
            ):
                file = manifest.manifest_path.rsplit("/", 1)[-1]
                raise MergeRefused(
                    f"Stopped before merging into {name}: its metadata file {file}"
                    " was written in a form this worker cannot rewrite safely."
                    " Rebuilding the table (CREATE TABLE ... AS SELECT) fixes it."
                )


# --- reading a data file -------------------------------------------------------------


def stream_file(
    table: Any, task: Any, projected: Any, deleted: Any, batch_rows: int = READ_ROWS
) -> Iterator[Any]:
    """One data file as batches of the ``projected`` schema, positions in
    ``deleted`` (sorted, unique int64) dropped.

    What ``ArrowScan`` does per file (projection by field id, missing columns
    filled, timestamps as the table has them) through PyIceberg's own helpers,
    but read with ``ParquetFile.iter_batches``, which decodes page by page.
    ArrowScan's dataset scanner decodes a whole row group before it yields from
    it, and a compacted file is one row group of ~1M rows: ~150-190 MiB of Arrow
    held per file, OOM-killed at a 330 MiB entry.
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
    downcast = metadata.format_version <= 2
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
            downcast_ns_timestamp_to_us=downcast,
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
        columns = [c.name for c in file_projected.columns]
        rows = (
            _batch_rows(parquet.metadata, batch_rows, READ_BYTES)
            if columns
            else batch_rows
        )
        start = 0
        for batch in parquet.iter_batches(
            batch_size=rows, columns=columns, use_threads=False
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
                    downcast_ns_timestamp_to_us=downcast,
                    projected_missing_fields=missing,
                    allow_timestamp_tz_mismatch=True,
                )
        if not columns:
            # None of the projected columns is in the file (added later): for
            # a key probe, nothing in it can match.
            return
        if start != task.file.record_count:
            raise MergeRefused(
                f"read {start} rows of {task.file.file_path.rsplit('/', 1)[-1]}, whose"
                f" metadata says {task.file.record_count}; positions cannot be trusted"
            )


def existing_deletes(table: Any, task: Any) -> Any:
    """The file positions an existing position delete removes, sorted, unique."""
    import numpy as np
    from pyiceberg.io.pyarrow import _read_all_delete_files

    if not task.delete_files:
        return np.array([], dtype=np.int64)
    positions = _read_all_delete_files(table.io, [task]).get(task.file.file_path, [])
    arrays = [c.to_numpy() for arr in positions for c in arr.chunks]
    if not arrays:
        return np.array([], dtype=np.int64)
    return np.unique(np.concatenate(arrays).astype(np.int64))


# --- writing ---------------------------------------------------------------------------


class Writer:
    """Data files for one table, outside any transaction; every path recorded
    before it is written, so a failed attempt can delete what it left."""

    def __init__(self, held: _Held) -> None:
        self.held = held
        self.write_uuid = uuid.uuid4()
        self.counter = itertools.count(0)
        self.paths: list[str] = []
        self.files: list[Any] = []
        self.rows = 0

    @property
    def streamable(self) -> bool:
        """One file per output, row group by row group: unpartitioned Parquet
        only. Otherwise PyIceberg's own writer, chunk by chunk (more files)."""
        from pyiceberg.table import TableProperties

        metadata = self.held.table.metadata
        fmt = metadata.properties.get(
            TableProperties.WRITE_FILE_FORMAT, TableProperties.WRITE_FILE_FORMAT_DEFAULT
        )
        return metadata.spec().is_unpartitioned() and str(fmt).lower() == "parquet"

    def output(self) -> _Output:
        return _Output(self)

    def delete_written(self) -> None:
        """Best effort: what this attempt wrote is reachable from no snapshot."""
        io = self.held.table.io
        for path in self.paths:
            try:
                io.delete(path)
            except FileNotFoundError:
                pass  # failed before its first byte
            except Exception as exc:  # noqa: BLE001 - report and go on
                logger.warning("Iceberg merge: could not delete %s: %s", path, exc)
        self.paths = []
        self.files = []

    def keep_written(self) -> None:
        """A commit that may have landed: its files may be the table's now."""
        logger.warning(
            "Iceberg merge: keeping %d written file(s) of %s, which a commit of"
            " unknown outcome may have made part of the table",
            len(self.paths),
            self.held.name,
        )
        self.paths = []


class _Output:
    """One output file (streamable tables), or chunked PyIceberg writes."""

    def __init__(self, writer: Writer) -> None:
        self.w = writer
        self._file: Any = None
        self._fo: Any = None
        self._path = ""
        self.arrow_bytes = 0
        self.rows = 0

    def write(self, chunk: Any) -> None:
        """``chunk``: a pa.Table in (a subset of) the table's schema."""
        from pyiceberg.io.pyarrow import _dataframe_to_data_files

        if chunk.num_rows == 0:
            return
        table = self.w.held.table
        if not self.w.streamable:
            for data_file in _dataframe_to_data_files(
                table_metadata=table.metadata,
                df=chunk,
                io=table.io,
                write_uuid=self.w.write_uuid,
                counter=self.w.counter,
            ):
                self.w.paths.append(data_file.file_path)
                self.w.files.append(data_file)
            self.rows += chunk.num_rows
            self.w.rows += chunk.num_rows
            return
        import pyarrow as pa
        from pyiceberg.io.fileformat import FileFormatFactory
        from pyiceberg.io.pyarrow import (
            ParquetFormatWriter,
            _to_requested_schema,
            pyarrow_to_schema,
        )
        from pyiceberg.manifest import FileFormat
        from pyiceberg.schema import sanitize_column_names
        from pyiceberg.table import DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE
        from pyiceberg.table.locations import load_location_provider
        from pyiceberg.utils.config import Config

        metadata = table.metadata
        table_schema = metadata.schema()
        sanitized = sanitize_column_names(table_schema)
        file_schema = sanitized if sanitized != table_schema else table_schema
        if self._file is None:
            provider = load_location_provider(
                table_location=metadata.location, table_properties=metadata.properties
            )
            name = f"00000-{next(self.w.counter)}-{self.w.write_uuid}.parquet"
            self._path = provider.new_data_location(data_file_name=name)
            self.w.paths.append(self._path)
            self._fo = table.io.new_output(self._path)
            self._file = ParquetFormatWriter(self._fo, file_schema, metadata.properties)
        downcast = Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE) or False
        task_schema = pyarrow_to_schema(
            chunk.schema,
            name_mapping=table_schema.name_mapping,
            downcast_ns_timestamp_to_us=downcast,
            format_version=metadata.format_version,
        )
        batches = [
            _to_requested_schema(
                requested_schema=file_schema,
                file_schema=task_schema,
                batch=batch,
                downcast_ns_timestamp_to_us=downcast,
                include_field_ids=True,
                format_model=FileFormatFactory.get(FileFormat.PARQUET),
            )
            for batch in chunk.to_batches()
        ]
        self._file.write(pa.Table.from_batches(batches))
        self.arrow_bytes += chunk.nbytes
        self.rows += chunk.num_rows
        self.w.rows += chunk.num_rows

    def close(self) -> None:
        from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
        from pyiceberg.typedef import Record

        if self._file is None:
            return
        statistics = self._file.close()
        metadata = self.w.held.table.metadata
        self.w.files.append(
            DataFile.from_args(
                content=DataFileContent.DATA,
                file_path=self._path,
                file_format=FileFormat.PARQUET,
                partition=Record(),
                file_size_in_bytes=len(self._fo),
                sort_order_id=None,
                spec_id=metadata.default_spec_id,
                equality_ids=None,
                key_metadata=None,
                **statistics.to_serialized_dict(),
            )
        )
        self._file = None
        self._fo = None


class _Chunker:
    """Collects batches into chunks of at most ``rows`` rows / CHUNK_BYTES."""

    def __init__(self, sink: Callable[[Any], None], rows: int) -> None:
        self.sink = sink
        self.rows = rows
        self.buf: list[Any] = []
        self.buf_rows = 0
        self.buf_bytes = 0

    def add(self, batch: Any) -> None:
        offset = 0
        while offset < batch.num_rows:
            piece = batch.slice(offset, self.rows - self.buf_rows)
            offset += piece.num_rows
            self.buf.append(piece)
            self.buf_rows += piece.num_rows
            self.buf_bytes += piece.nbytes
            if self.buf_rows >= self.rows or self.buf_bytes >= CHUNK_BYTES:
                self.flush()

    def flush(self) -> None:
        import pyarrow as pa

        if not self.buf:
            return
        chunk = pa.Table.from_batches(self.buf)
        self.buf = []
        self.buf_rows = 0
        self.buf_bytes = 0
        self.sink(chunk)
        del chunk
        _release()


# --- committing ------------------------------------------------------------------------


def _without_inner_retry(table: Any) -> None:
    """Offer the commit once, rebase never (iceberg-maintenance's, which says
    why: PyIceberg's rebase checks for new deletes only in snapshots labelled
    delete or overwrite). The property stays in memory; a commit sends only its
    own updates."""
    from pyiceberg.table import TableProperties

    table.metadata = table.metadata.model_copy(
        update={
            "properties": {
                **table.metadata.properties,
                TableProperties.COMMIT_NUM_RETRIES: "0",
            }
        }
    )


def _unavailable() -> tuple[type[BaseException], ...]:
    """Catalog errors that say "not there" rather than "no": retried."""
    import requests
    from pyiceberg.exceptions import ServerError, ServiceUnavailableError

    return (
        requests.exceptions.ConnectionError,
        requests.exceptions.Timeout,
        ServiceUnavailableError,
        ServerError,
    )


def commit(
    open_table: Callable[[], Any],
    name: str,
    base: int | None,
    replaced: list[Any],
    writer: Writer,
    marker: str,
    *,
    attempts: int = COMMIT_ATTEMPTS,
    backoff: float = COMMIT_BACKOFF_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """One overwrite: ``replaced`` out, ``writer.files`` in, ``marker`` on it.

    Copied in spirit from iceberg-maintenance's ``commit_swap``. ``commit``
    owns what happens to the written files, on every way out: it deletes them
    only when the table provably does not and cannot point at them (the
    marker is absent from a table whose head has moved past ``base``, so no
    request of ours that asserted ``base`` can land any more), and keeps them
    (for the orphan sweep) whenever that is not proven.
    """
    from pyiceberg.exceptions import CommitFailedException, ValidationException

    unavailable = _unavailable()
    last: BaseException | None = None
    # An attempt whose request may have reached the catalog: a reset or a
    # timeout after the POST can still land, and a later refusal is then
    # likely our own first attempt.
    maybe_sent = False

    def settle(reason: str, cause: BaseException | None) -> None:
        """Head moved or the commit was refused: was it us?"""
        try:
            table = open_table()
        except Exception as exc:  # noqa: BLE001 - cannot tell: keep
            writer.keep_written()
            raise MergeConflict(
                f"{reason}, and {name} could not be re-read ({exc}); its files"
                " are kept and the merge starts over"
            ) from cause
        if landed(table, marker):
            logger.info("Iceberg merge: %s had committed after all", name)
            writer.paths = []  # the table's now
            return
        if maybe_sent and _snapshot_id(table) == base:
            # Refused, but the table has not moved: an earlier request of
            # ours may still be in flight.
            writer.keep_written()
        else:
            writer.delete_written()
        raise MergeConflict(f"{reason}; the merge starts over") from cause

    try:
        for attempt in range(1, max(attempts, 1) + 1):
            try:
                table = open_table()
            except unavailable as exc:
                last = exc
                _wait(name, attempt, attempts, backoff, exc, sleep)
                continue
            except BaseException:
                writer.keep_written() if maybe_sent else writer.delete_written()
                raise
            head = _snapshot_id(table)
            if head != base:
                settle(
                    f"{name} changed while merging (snapshot {base} -> {head})", None
                )
                writer.paths = []  # the table's now
                return
            try:
                _without_inner_retry(table)
                txn = table.transaction()
                update = txn.update_snapshot(snapshot_properties={MARKER: marker})
                if replaced:
                    with update.overwrite() as overwrite:
                        for data_file in replaced:
                            overwrite.delete_data_file(data_file)
                        for data_file in writer.files:
                            overwrite.append_data_file(data_file)
                else:
                    with update.fast_append() as append:
                        for data_file in writer.files:
                            append.append_data_file(data_file)
            except BaseException:
                # Nothing of this attempt was sent.
                writer.keep_written() if maybe_sent else writer.delete_written()
                raise
            try:
                txn.commit_transaction()
                writer.paths = []  # the table's now
                return
            except (CommitFailedException, ValidationException) as exc:
                settle(f"commit to {name} refused: {exc}", exc)
                writer.paths = []  # the table's now
                return
            except unavailable as exc:
                maybe_sent = True
                last = exc
                _wait(name, attempt, attempts, backoff, exc, sleep)
            except Exception as exc:  # CommitStateUnknown and anything unforeseen
                maybe_sent = True  # an interrupt from here on keeps the files
                try:
                    if landed(open_table(), marker):
                        writer.paths = []  # the table's now
                        return
                except Exception:  # noqa: BLE001, S110 - cannot tell: keep
                    pass
                writer.keep_written()
                raise MergeConflict(
                    f"the commit to {name} may or may not have landed"
                    f" ({type(exc).__name__}: {exc}); its files are kept and the"
                    " merge starts over"
                ) from exc
            except BaseException:
                writer.keep_written()
                raise
        # The last attempt may have reached the catalog: keep what it points at.
        writer.keep_written()
        raise MergeConflict(
            f"the catalog did not take the commit to {name} after {attempts}"
            f" attempts ({type(last).__name__}: {last}); the merge starts over"
        ) from last
    except BaseException:
        # Anything not settled above (an interrupt in the backoff sleep, say):
        # after a request that may have landed, keep; otherwise nothing of
        # ours is in the table. Settled paths were already forgotten.
        if writer.paths:
            writer.keep_written() if maybe_sent else writer.delete_written()
        raise


def _wait(
    name: str,
    attempt: int,
    attempts: int,
    backoff: float,
    exc: BaseException,
    sleep: Callable[[float], None],
) -> None:
    if attempt >= attempts:
        return
    delay = backoff * 2 ** (attempt - 1)
    logger.warning(
        "Iceberg merge: commit to %s, attempt %d/%d: %s; retrying in %.0fs",
        name,
        attempt,
        attempts,
        type(exc).__name__,
        delay,
    )
    sleep(delay)


# --- one table ---------------------------------------------------------------------------


@dataclass
class TablePlan:
    """What to merge into one table of the chain."""

    name: str
    package: _Package | None  # this table's rows in the package
    # Matching: the package side (an index over these package columns) ...
    index_package: _Package | None
    index_columns: list[str]
    # ... looked up in these table columns.
    probe_columns: list[str]
    unique: bool  # a key twice in the package is refused
    insert_only: bool  # matched rows are kept, and their package rows dropped
    # A package row whose `drop_column` is flagged is not written: the root's
    # hard_delete hint (bool: true; else: not null) ...
    drop_column: str | None = None
    drop_is_bool: bool = False
    # ... or whose `drop_in_column` is in `drop_in` (children of hard-deleted
    # roots).
    drop_in_column: str | None = None
    drop_in: Any = None
    drop_in_codec: KeyCodec | None = None


@dataclass
class TableResult:
    name: str
    skipped: str | None = None
    matched: int = 0
    passes: int = 0
    files_probed: int = 0
    files_rewritten: int = 0
    files_written: int = 0
    rows_rewritten: int = 0
    rows_written: int = 0
    bytes_written: int = 0
    bytes_replaced: int = 0
    seconds: float = 0.0
    extra: dict[str, Any] = field(default_factory=dict)


def merge_table(
    plan: TablePlan,
    open_table: Callable[[], Any],
    marker: str,
    *,
    credential_refresh: int,
    chunk_rows: int = CHUNK_ROWS,
    budget: int | None = None,
) -> TableResult:
    """Merge the package's rows for one table; see the module docstring."""
    import numpy as np
    import pyarrow as pa

    started = time.monotonic()
    result = TableResult(plan.name)
    held = _Held(open_table, plan.name, credential_refresh)
    table = held.table
    if landed(table, marker):
        result.skipped = "already merged by an earlier attempt"
        telemetry.add_event("iceberg.merge_replayed", {telemetry.ATTR_TABLE: plan.name})
        logger.info("Iceberg merge: %s already has %s, skipped", plan.name, marker)
        return result
    gates(table)

    schema = table.schema()
    tasks = list(table.scan().plan_files()) if held.base is not None else []

    # 2-3. key index and probe
    masks: dict[str, Any] = {}
    deleted_cache: dict[str, Any] = {}
    matched_rows: Any = None
    if plan.index_package is not None and plan.index_columns and (tasks or plan.unique):
        for column in plan.probe_columns:
            if column not in schema.column_names:
                raise MergeRefused(f"{plan.name} has no column {column} to merge on")
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        key_schema = schema.select(*plan.probe_columns)
        key_arrow = schema_to_pyarrow(key_schema)
        types = [key_arrow.field(c).type for c in plan.probe_columns]
        index = KeyIndex(
            plan.index_package,
            plan.index_columns,
            types,
            positions=plan.insert_only,
            unique=plan.unique,
            what="key" if plan.unique else plan.index_columns[0],
            budget=budget,
        )
        result.passes = index.k
        logger.info(
            "Iceberg merge: %s: %d key(s), %.1f MB of keys, %d pass(es) of <=%.1f MB"
            " [%s]",
            plan.name,
            index.count,
            index.key_bytes / 1e6,
            index.k,
            index.budget / 1e6,
            _mem(),
        )
        if plan.insert_only:
            matched_rows = np.zeros(index.count, dtype=np.bool_)
        field_ids = [schema.find_field(c).field_id for c in plan.probe_columns]
        prunable = index.codec.fast and _prunable(
            schema.find_field(plan.probe_columns[0])
        )
        for part in index.partitions():
            if not tasks or len(part.keys) == 0:
                continue
            for task in tasks:
                if prunable and not _overlaps(task, field_ids[0], schema, part):
                    continue
                held.checkpoint()
                result.files_probed += 1
                _probe_file(
                    held.table,
                    task,
                    key_schema,
                    plan.probe_columns,
                    index,
                    part,
                    masks,
                    deleted_cache,
                    matched_rows,
                )
        del deleted_cache
        _release(collect=True)
    result.matched = int(sum(int(m.sum()) for m in masks.values()))

    writer = Writer(held)
    replaced: list[Any] = []
    try:
        # 4. rewrite every file with a match, once, one output file each
        for task in tasks:
            mask = masks.pop(task.file.file_path, None)
            if mask is None or (plan.insert_only or not mask.any()):
                continue
            held.checkpoint()
            drop = np.union1d(existing_deletes(held.table, task), np.flatnonzero(mask))
            del mask
            out = writer.output()
            chunker = _Chunker(out.write, chunk_rows)
            for batch in stream_file(held.table, task, schema, drop):
                result.rows_rewritten += batch.num_rows
                chunker.add(batch)
            chunker.flush()
            out.close()
            replaced.append(task.file)
            result.bytes_replaced += task.file.file_size_in_bytes
            _release(collect=True)
        masks.clear()

        # 5. the package's rows
        if plan.package is not None:
            out = writer.output()

            def sink(chunk: Any) -> None:
                nonlocal out
                out.write(_conform(chunk, held.table))
                if out.arrow_bytes >= PACKAGE_FILE_BYTES:
                    out.close()
                    held.checkpoint()
                    out = writer.output()

            chunker = _Chunker(sink, chunk_rows)
            row = 0
            for batch in plan.package.batches():
                n = batch.num_rows
                keep = _keep(plan, batch, row, matched_rows)
                row += n
                if keep is not None:
                    batch = batch.filter(pa.array(keep))
                if batch.num_rows:
                    chunker.add(batch)
            chunker.flush()
            out.close()
        _release(collect=True)

        result.files_rewritten = len(replaced)
        result.files_written = len(writer.files)
        result.rows_written = writer.rows - result.rows_rewritten
        result.bytes_written = sum(f.file_size_in_bytes for f in writer.files)
        if not replaced and not writer.files:
            result.skipped = "nothing to change"
            return result
        # 7. commit
        commit(open_table, plan.name, held.base, replaced, writer, marker)
    except BaseException:
        # Before the commit nothing points at what was written. ``commit``
        # settles its files itself on every way out and forgets their paths,
        # so this deletes nothing it kept. A kill leaves them: unreachable,
        # for the orphan sweep.
        writer.delete_written()
        raise
    finally:
        result.seconds = time.monotonic() - started
    return result


def _conform(chunk: Any, table: Any) -> Any:
    """A package chunk as Iceberg writes it: dlt's casts with the table in hand
    (a binary column keeps the fixed or variable length the table has)."""
    from dlt.common.libs.pyiceberg import ensure_iceberg_compatible_arrow_data

    try:
        return ensure_iceberg_compatible_arrow_data(chunk, table)
    except (ValueError, TypeError) as exc:
        raise MergeRefused(f"the data does not fit the table: {exc}") from exc


def _keep(plan: TablePlan, batch: Any, row: int, matched_rows: Any) -> Any | None:
    """Which package rows of ``batch`` (starting at package row ``row``) are
    written; None for all of them."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    keep = None
    n = batch.num_rows
    if matched_rows is not None:
        keep = ~matched_rows[row : row + n]
    if plan.drop_column and plan.drop_column in batch.schema.names:
        flag = batch.column(plan.drop_column)
        if pa.types.is_null(flag.type):
            flag = pa.array([False] * len(flag)) if plan.drop_is_bool else flag
        if plan.drop_is_bool:
            flagged = pc.fill_null(flag, False).to_numpy(zero_copy_only=False)
        else:
            flagged = flag.is_valid().to_numpy(zero_copy_only=False)
        flagged = np.asarray(flagged, dtype=np.bool_)
        keep = ~flagged if keep is None else keep & ~flagged
    if (
        plan.drop_in_column
        and plan.drop_in is not None
        and len(plan.drop_in)
        and plan.drop_in_codec is not None
        and plan.drop_in_column in batch.schema.names
    ):
        encoded, valid = plan.drop_in_codec.encode(
            [batch.column(plan.drop_in_column).cast(plan.drop_in_codec.types[0])]
        )
        at = np.searchsorted(plan.drop_in, encoded)
        at[at == len(plan.drop_in)] = 0
        hit = valid & (plan.drop_in[at] == encoded)
        keep = ~hit if keep is None else keep & ~hit
    return keep


def _prunable(nested_field: Any) -> bool:
    from pyiceberg.types import DateType, IntegerType, LongType, TimestampType

    return isinstance(
        nested_field.field_type, (IntegerType, LongType, DateType, TimestampType)
    )


def _overlaps(task: Any, field_id: int, schema: Any, part: _Partition) -> bool:
    """Whether a key of the partition can be in the file, by its key bounds."""
    import numpy as np
    from pyiceberg.conversions import from_bytes

    lower = (task.file.lower_bounds or {}).get(field_id)
    upper = (task.file.upper_bounds or {}).get(field_id)
    if lower is None or upper is None:
        return True
    field_type = schema.find_field(field_id).field_type
    try:
        lo = int(from_bytes(field_type, lower))
        hi = int(from_bytes(field_type, upper))
    except (TypeError, ValueError):
        return True
    i = int(np.searchsorted(part.keys, lo, side="left"))
    return i < len(part.keys) and int(part.keys[i]) <= hi


def _probe_file(
    table: Any,
    task: Any,
    key_schema: Any,
    columns: list[str],
    index: KeyIndex,
    part: _Partition,
    masks: dict[str, Any],
    deleted_cache: dict[str, Any],
    matched_rows: Any,
) -> None:
    """Set the mask of every position of ``task``'s file whose key is in
    ``part``, skipping positions an existing delete removes."""
    import numpy as np

    keys = part.keys
    path = task.file.file_path
    position = 0
    empty = np.array([], dtype=np.int64)
    for batch in stream_file(table, task, key_schema, empty, index.codec.batch_rows):
        n = batch.num_rows
        arrays = [batch.column(c) for c in columns]
        encoded, valid = index.codec.encode(arrays)
        at = np.searchsorted(keys, encoded)
        at[at == len(keys)] = 0
        hit = valid & (keys[at] == encoded)
        hits = np.flatnonzero(hit)
        if len(hits):
            if task.delete_files:
                deleted = deleted_cache.get(path)
                if deleted is None:
                    deleted = existing_deletes(table, task)
                    deleted_cache[path] = deleted
                live = ~np.isin(hits + position, deleted, assume_unique=False)
                hits = hits[live]
            if len(hits):
                mask = masks.get(path)
                if mask is None:
                    mask = np.zeros(task.file.record_count, dtype=np.bool_)
                    masks[path] = mask
                mask[hits + position] = True
                if matched_rows is not None and part.positions is not None:
                    matched_rows[part.positions[at[hits]]] = True
        position += n


# --- the chain -----------------------------------------------------------------------------


def _strategy(load_table: Any) -> str:
    strategy = load_table.get("x-merge-strategy") or "upsert"
    if strategy not in ("upsert", "insert-only"):
        raise MergeRefused(
            f'Merge strategy "{strategy}" is not supported for Iceberg tables.'
            f' Table: "{load_table["name"]}".'
        )
    return strategy


def _create_table(job: Any, name: str, arrow_schema: Any) -> None:
    """Create ``name`` as dlt's own Iceberg job does for a missing table."""
    from dlt.common.libs.pyiceberg import create_table
    from dlt.destinations.impl.filesystem.filesystem import (
        TABLE_PROPERTIES_HINT,
        get_partition_specs,
    )

    client = job._job_client
    load_table = client.prepare_load_table(name)
    config_properties = client.config.iceberg_table_properties
    adapter_properties = load_table.get(TABLE_PROPERTIES_HINT)
    properties = (
        {**(config_properties or {}), **(adapter_properties or {})}
        if config_properties or adapter_properties
        else None
    )
    create_table(
        client.get_open_table_catalog("iceberg"),
        f"{client.dataset_name}.{name}",
        table_location=client.get_open_table_location("iceberg", name),
        schema=arrow_schema,
        properties=properties,
        partition_fields=[
            (spec.source_column, spec.get_transform(), spec.partition_field)
            for spec in get_partition_specs(load_table, job._schema.name)
        ],
    )


def _opener(job: Any, name: str, package: _Package | None) -> Callable[[], Any] | None:
    """Open ``name`` evolved to the package's schema, creating it if missing;
    returns the plain opener for later re-opens, or None when the table does
    not exist and the package has no rows for it."""
    from dlt.common.destination.exceptions import DestinationUndefinedEntity

    from dlt_worker.iceberg_stream import nullable_schema, relax_missing_required

    client = job._job_client

    def plain() -> Any:
        return client.load_open_table("iceberg", name)

    try:
        table = plain()
    except DestinationUndefinedEntity:
        if package is None:
            return None
        _create_table(job, name, package.schema())
        table = plain()
    if package is not None:
        data_schema = package.schema()
        evolve = nullable_schema(data_schema, table.schema())
        try:
            table = client.load_open_table("iceberg", name, schema=evolve)
        except ValueError as exc:
            if "Incompatible change" not in str(exc):
                raise
            raise MergeRefused(
                f"Iceberg merge: cannot evolve the schema of {name}: {exc}"
            ) from exc
        relax_missing_required(table, set(data_schema.names), name)
    return plain


def run(
    job: Any,
    chunk_rows: int = CHUNK_ROWS,
    credential_refresh: int = 15 * 60,
    budget: int | None = None,
) -> list[TableResult]:
    """Merge one table chain of a load package (one dlt follow-up job)."""
    from dlt.common.schema.utils import (
        get_columns_names_with_prop,
        get_first_column_name_with_prop,
        get_nested_tables,
        get_root_table,
    )
    from dlt.common.storages.load_package import ParsedLoadJobFileName

    schema = job._schema
    root = str(get_root_table(schema.tables, job.load_table_name)["name"])
    client = job._job_client
    root_table = client.prepare_load_table(root)
    strategy = _strategy(root_table)
    insert_only = strategy == "insert-only"
    load_id = job._load_id

    files: dict[str, list[str]] = {}
    for path in sorted(job.file_paths or []):
        parsed = ParsedLoadJobFileName.parse(os.path.basename(path))
        files.setdefault(parsed.table_name, []).append(path)

    def package(name: str) -> _Package | None:
        paths = files.get(name)
        return _Package(paths) if paths else None

    naming = schema.naming
    dlt_id = naming.normalize_identifier("_dlt_id")
    root_id = naming.normalize_identifier("_dlt_root_id")
    keys = get_columns_names_with_prop(root_table, "primary_key")
    if not keys:
        raise MergeRefused(
            f"Iceberg merge into {root} needs a primary key; none is set"
        )
    hard_delete = None
    hard_delete_bool = False
    if not insert_only:
        flagged = get_columns_names_with_prop(root_table, "hard_delete")
        if flagged:
            hard_delete = flagged[0]
            hard_delete_bool = (
                root_table["columns"][hard_delete].get("data_type") == "bool"
            )

    logger.info(
        "Iceberg merge: %s %s, load %s, %d table(s) with rows [%s]",
        strategy,
        root,
        load_id,
        len(files),
        _mem(),
    )
    results: list[TableResult] = []
    root_package = package(root)

    # The root.
    open_root = _opener(job, root, root_package)
    if open_root is not None and root_package is not None:
        plan = TablePlan(
            name=root,
            package=root_package,
            index_package=root_package,
            index_columns=keys,
            probe_columns=keys,
            unique=True,
            insert_only=insert_only,
            drop_column=hard_delete,
            drop_is_bool=hard_delete_bool,
        )
        results.append(
            _traced(
                plan,
                open_root,
                f"{load_id}:{root}",
                credential_refresh,
                chunk_rows,
                budget,
            )
        )

    # The nested tables, parents first.
    nested = [str(t["name"]) for t in get_nested_tables(schema.tables, root)][1:]
    drop_in = None
    drop_in_codec = None
    if nested and hard_delete and root_package is not None:
        drop_in, drop_in_codec = _hard_deleted_ids(
            root_package, hard_delete, hard_delete_bool, dlt_id
        )
    for name in nested:
        nested_package = package(name)
        open_nested = _opener(job, name, nested_package)
        if open_nested is None:
            continue
        if insert_only:
            unique = (
                get_first_column_name_with_prop(
                    client.prepare_load_table(name), "unique"
                )
                or dlt_id
            )
            plan = TablePlan(
                name=name,
                package=nested_package,
                index_package=nested_package,
                index_columns=[unique],
                probe_columns=[unique],
                unique=False,
                insert_only=True,
            )
        else:
            if root_package is not None and dlt_id not in root_package.schema().names:
                raise MergeRefused(
                    f"the rows of {root} carry no {dlt_id}, so the rows of {name}"
                    " that belong to them cannot be found"
                )
            plan = TablePlan(
                name=name,
                package=nested_package,
                index_package=root_package,
                index_columns=[dlt_id],
                probe_columns=[root_id],
                unique=False,
                insert_only=False,
                drop_in_column=root_id,
                drop_in=drop_in,
                drop_in_codec=drop_in_codec,
            )
        results.append(
            _traced(
                plan,
                open_nested,
                f"{load_id}:{name}",
                credential_refresh,
                chunk_rows,
                budget,
            )
        )
    return results


def _hard_deleted_ids(
    package: _Package, column: str, is_bool: bool, dlt_id: str
) -> tuple[Any, KeyCodec]:
    """The sorted, encoded ``_dlt_id`` of every hard-deleted root row."""
    import numpy as np
    import pyarrow as pa
    import pyarrow.compute as pc

    ids = []
    width = 0
    for batch in package.batches([column, dlt_id]):
        flag = batch.column(column)
        if pa.types.is_null(flag.type):
            continue  # in no file of the package: nothing flagged
        flagged = pc.fill_null(flag, False) if is_bool else flag.is_valid()
        chosen = batch.column(dlt_id).filter(flagged)
        if len(chosen):
            ids.append(chosen.cast(pa.large_string()))
            width = max(width, KeyCodec.byte_lengths(chosen))
    codec = KeyCodec([pa.large_string()], [width])
    if not ids:
        return np.array([], dtype=codec.dtype), codec
    encoded, _ = codec.encode([pa.concat_arrays(ids)])
    return np.unique(encoded), codec


def _traced(
    plan: TablePlan,
    open_table: Callable[[], Any],
    marker: str,
    credential_refresh: int,
    chunk_rows: int,
    budget: int | None,
) -> TableResult:
    with telemetry.tracer.start_as_current_span(
        "dlt_worker.iceberg.merge",
        attributes={telemetry.ATTR_TABLE: plan.name},
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        try:
            result = merge_table(
                plan,
                open_table,
                marker,
                credential_refresh=credential_refresh,
                chunk_rows=chunk_rows,
                budget=budget,
            )
        except Exception as exc:
            span.set_status(telemetry.error_status(type(exc).__name__))
            raise
        span.set_attributes(
            {
                "dlt_worker.iceberg.merge.matched": result.matched,
                "dlt_worker.iceberg.merge.passes": result.passes,
                "dlt_worker.iceberg.merge.files_rewritten": result.files_rewritten,
                "dlt_worker.iceberg.merge.bytes_written": result.bytes_written,
                "dlt_worker.iceberg.merge.bytes_replaced": result.bytes_replaced,
            }
        )
    logger.info(
        "Iceberg merge: %s %s: %d matched, %d pass(es), %d file(s) probed,"
        " %d rewritten (%d rows), %d written (%d package rows), %.1f MB written,"
        " %.1f MB replaced, %.1fs [%s]",
        plan.name,
        f"skipped ({result.skipped})" if result.skipped else "merged",
        result.matched,
        result.passes,
        result.files_probed,
        result.files_rewritten,
        result.rows_rewritten,
        result.files_written,
        result.rows_written,
        result.bytes_written / 1e6,
        result.bytes_replaced / 1e6,
        result.seconds,
        _mem(),
    )
    return result


# --- one follow-up job per merge chain ------------------------------------------------------


def install_followup_patch() -> None:
    """Make dlt give a merge chain one follow-up job holding all its files.

    dlt's filesystem destination has ``batch_table_chain = False``: one job per
    table, and only for tables with files in the package, so a nested table
    whose parents all have empty lists now gets no job and keeps its old rows.
    For a chain whose root merges into Iceberg, this returns one job holding
    every file of the chain, named after a root file. Other chains are
    unchanged. Idempotent.
    """
    from dlt.common.storages import FileStorage
    from dlt.destinations.impl.filesystem.filesystem import FilesystemClient
    from dlt.destinations.job_impl import ReferenceFollowupJobRequest

    original = FilesystemClient.get_reference_followup_job_requests
    if getattr(original, "_dlt_worker_merge_chain", False):
        return

    def get_reference_followup_job_requests(
        self: Any, table_chain: Sequence[Any], completed_table_chain_jobs: Any
    ) -> list[Any]:
        root = table_chain[0]
        if (
            root.get("write_disposition") != "merge"
            or root.get("table_format") != "iceberg"
        ):
            return original(self, table_chain, completed_table_chain_jobs)
        names = {t["name"] for t in table_chain}
        jobs = [
            job
            for job in completed_table_chain_jobs or []
            if job.job_file_info.table_name in names
        ]
        if not jobs:
            return []
        first = next(
            (j for j in jobs if j.job_file_info.table_name == root["name"]), jobs[0]
        )
        file_name = FileStorage.get_file_name_from_file_path(first.file_path)
        return [ReferenceFollowupJobRequest(file_name, [j.file_path for j in jobs])]

    setattr(get_reference_followup_job_requests, "_dlt_worker_merge_chain", True)  # noqa: B010
    setattr(get_reference_followup_job_requests, "__wrapped__", original)  # noqa: B010
    setattr(  # noqa: B010
        FilesystemClient,
        "get_reference_followup_job_requests",
        get_reference_followup_job_requests,
    )
