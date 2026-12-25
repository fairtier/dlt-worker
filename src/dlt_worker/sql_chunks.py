"""sql_database chunks sized by bytes, not by a row count.

dlt's ``sql_database`` reads a table in chunks of ``chunk_size`` rows (50,000
by default), and what a chunk holds while it is read is mostly the rows as
Python objects: a 65-column row of ~1.2 KB in Postgres is ~4.6 KB of tuple,
strings, ``Decimal`` and ``datetime`` objects as ``sys.getsizeof`` counts
them, and the driver's copy, the converted item (Arrow, or a dict a row) and
the allocator come on top. Measured on the bench (``scripts/pg-merge-bench``,
``run.sh probe``): reading that table at 50,000 rows a chunk held ~17-19 KB a
row above the process's entry, 820-920 MiB with either backend, where the
worker's whole limit is 640Mi. dlt's writer adds next to nothing: it flushes
a chunk of 5,000 rows or more as it arrives. Its other knobs
(``file_max_bytes``, extract workers) do not touch what a chunk holds.

So the chunk's row count comes from a byte budget instead: what the cgroup
has left when the first table starts (``memory.max`` minus its anonymous
memory, minus a reserve for the rest of the run), divided by what a row of
*this* table is measured to hold. The first chunk is small; every chunk then
measures a sample of its rows and sizes the next one, so a table whose rows
grow along the way shrinks its chunks with them. The row count never exceeds
``chunk_size``: dlt's default (or dlt config), or what the pipeline set
(``source_config.chunk_size``), which is kept when it fits and clamped, with
a warning, when it does not.

The loader also lets go of a chunk's rows before it fetches the next one,
which dlt's own loop does not (its loop variables keep the last chunk's rows
and item while the next is fetched): ~25% less for ``pyarrow`` at 50,000
rows, nothing measurable for ``sqlalchemy``.

Only the ``sqlalchemy`` and ``pyarrow`` backends are sized, the two the
worker allows; anything else is dlt's loop unchanged.
"""

from __future__ import annotations

import logging
import os
import sys
import weakref
from collections.abc import Iterator, Sequence
from typing import Any, ClassVar

from dlt.sources.sql_database.helpers import TableLoader

from dlt_worker import memory

logger = logging.getLogger(__name__)

MIB = 1024 * 1024

# The first chunk, before a row of the table has been measured: small, so a
# table of large rows does not overshoot before it is measured.
FIRST_CHUNK_ROWS = 100
# The budget alone decides how few: a table of rows of megabytes gets chunks
# of a few rows, and the round trips cost nothing next to the bytes.
MIN_CHUNK_ROWS = 1
# Rows sampled from each chunk to measure it.
SAMPLE_ROWS = 256

# Bytes of anonymous memory one row holds, per byte of the row's Python
# objects as sys.getsizeof counts them, at the run's peak above the anon the
# first table started at. Measured on the 65-column and the 8-column bench
# tables (scripts/pg-merge-bench README "Extract"):
# - pyarrow: reading holds 2.7-2.8 (the driver's copy of the chunk, the rows,
#   the Arrow table), the whole run 3.3 at its peak.
# - sqlalchemy: reading holds 3.7-4.4 (a dict a row on top), but normalize is
#   the peak: it reads the extract's file a chunk (one line) at a time, as
#   dicts again, while what the extract freed is still partly held; 6.1 over
#   the whole run at 13,800-row chunks of the wide table.
HOLD_FACTOR = {"pyarrow": 3.0, "sqlalchemy": 6.0}
# What the run holds above the anon at the first table's start besides the
# chunks: pyarrow's own pool and import once it is first used (~60-70 MiB
# measured), dlt's writer and its file, glibc's fragmentation.
EXTRACT_RESERVE = 160 * MIB
# The chunk budget never goes below this, however little the cgroup has left:
# a run that cannot fit a chunk of this size fails as it would have anyway.
MIN_BUDGET = 16 * MIB
# Without a cgroup memory limit (a laptop, a test): the chunk budget.
NO_CGROUP_BUDGET_ENV = "EXTRACT_CHUNK_BUDGET_MIB"
NO_CGROUP_BUDGET_MIB = 256


def chunk_budget() -> int:
    """Bytes one chunk may hold, from what the cgroup has left now."""
    limit = memory.cgroup_limit()
    if limit is None:
        try:
            mib = int(os.environ.get(NO_CGROUP_BUDGET_ENV, NO_CGROUP_BUDGET_MIB))
        except ValueError:
            mib = NO_CGROUP_BUDGET_MIB
        return max(mib * MIB, MIN_BUDGET)
    return max(limit - memory.cgroup_anon() - EXTRACT_RESERVE, MIN_BUDGET)


def flush_every_chunk(pipeline_name: str | None) -> None:
    """Have dlt's extract write every chunk to its file as it arrives.

    Its writer buffers items until it holds ``buffer_max_items`` rows (5,000);
    a chunk of that many rows or more is written at once anyway, but a table
    of large rows gets smaller chunks, and 5,000 of its rows would sit in the
    buffer on top of the chunk. The ``sqlalchemy`` backend's file has a line a
    write, and normalize reads a line at once: with this a line is a chunk,
    sized by the same budget.

    Set in the run's environment (the run child runs one pipeline), in the
    ``sources`` section, where the extract's writer reads it and normalize's
    does not, under the pipeline's own name too.
    """
    from dlt.common.configuration.providers import EnvironProvider

    keys = [EnvironProvider.get_key_name("buffer_max_items", "sources", "data_writer")]
    if pipeline_name:
        keys.append(
            EnvironProvider.get_key_name(
                "buffer_max_items", pipeline_name, "sources", "data_writer"
            )
        )
    for key in keys:
        os.environ[key] = "1"


def _value_bytes(value: Any) -> int:
    size = sys.getsizeof(value)
    # JSON columns come back as dicts and lists: one level down is enough to
    # see a document's size without walking it all.
    if isinstance(value, dict):
        size += sum(sys.getsizeof(k) + sys.getsizeof(v) for k, v in value.items())
    elif isinstance(value, (list, tuple)):
        size += sum(sys.getsizeof(v) for v in value)
    return size


def row_bytes(rows: Sequence[Any]) -> int:
    """Python bytes of one row of ``rows``, measured on an even sample.

    The largest of the sample's rows, not the mean: a chunk sized by the mean
    of short rows overshoots on the long ones.
    """
    n = len(rows)
    if n == 0:
        return 0
    step = max(n // SAMPLE_ROWS, 1)
    widest = 0
    for i in range(0, n, step):
        row = rows[i]
        data = getattr(row, "_data", row)
        widest = max(widest, sys.getsizeof(row) + sum(_value_bytes(v) for v in data))
    return widest


def rows_for(budget: int, per_row: int, cap: int, backend: str) -> int:
    """The row count of the next chunk: what fits ``budget``, within bounds."""
    if per_row <= 0:
        return cap
    fits = int(budget / (per_row * HOLD_FACTOR[backend]))
    return max(min(fits, cap), min(MIN_CHUNK_ROWS, cap))


class ByteBudgetTableLoader(TableLoader):
    """dlt's TableLoader with chunks sized by bytes (module docstring).

    dlt reads the tables of one source side by side (its extract's
    ``round_robin``), each with a chunk alive, so the budget is one for the
    process, taken when the first table starts, and shared by the tables
    being read at the time.
    """

    # Set on the class a pipeline with source_config.chunk_size gets
    # (loader_class): a clamp is then the customer's to know about.
    explicit_chunk_size = False

    # The loaders whose tables are being read. Weak: a generator dlt drops
    # without closing it takes its loader out when it is collected.
    _live: ClassVar[weakref.WeakSet[ByteBudgetTableLoader]] = weakref.WeakSet()
    _budget: ClassVar[int] = 0

    @classmethod
    def loader_class(cls, explicit_chunk_size: bool) -> type[ByteBudgetTableLoader]:
        if not explicit_chunk_size:
            return cls
        return type("ExplicitChunkTableLoader", (cls,), {"explicit_chunk_size": True})

    def _convert_result(
        self, result: Any, backend_kwargs: dict[str, Any]
    ) -> Iterator[Any]:
        if self.backend not in HOLD_FACTOR:
            yield from super()._convert_result(result, backend_kwargs)
            return
        base = ByteBudgetTableLoader
        if not base._live:
            base._budget = chunk_budget()
            logger.info(
                "Extract chunk budget %d MiB (%s)",
                base._budget // MIB,
                memory.describe(),
            )
        base._live.add(self)
        try:
            yield from self._chunks(result, backend_kwargs)
        finally:
            base._live.discard(self)
            if not base._live:
                # The last table is read: what its chunks held goes back
                # before normalize, which runs in this process next.
                memory.release_memory()

    def _chunks(self, result: Any, backend_kwargs: dict[str, Any]) -> Iterator[Any]:
        base = ByteBudgetTableLoader
        cap = max(int(self.chunk_size), 1)
        columns = list(result.keys())
        size = min(cap, FIRST_CHUNK_ROWS)
        smallest = cap
        while True:
            # SQLAlchemy's fetchmany takes from the driver what its buffer
            # lacks of ``size`` (its buffer is then empty again), so the rows
            # are held here and in the driver's last result, nowhere else.
            rows = result.fetchmany(size)
            if not rows:
                break
            per_row = row_bytes(rows)
            item = self._convert(rows, columns, backend_kwargs)
            # dlt's loop keeps the chunk's rows while it waits for the next
            # one; these go now.
            del rows
            yield item
            del item
            # glibc keeps a freed chunk's pages (tuples and dicts of a wide
            # row are malloc'd, not pymalloc's): without this they are still
            # counted when normalize starts.
            memory.trim_heap()
            size = rows_for(
                base._budget // max(len(base._live), 1), per_row, cap, self.backend
            )
            if size < smallest:
                if smallest == cap:
                    self._report_clamp(size, cap, per_row, base._budget)
                smallest = size

    def _convert(
        self, rows: list[Any], columns: list[str], backend_kwargs: dict[str, Any]
    ) -> Any:
        """One chunk as dlt's TableLoader._convert_result converts it (dlt 1.34)."""
        if self.backend == "sqlalchemy":
            return [dict(row._mapping) for row in rows]
        from dlt.sources.sql_database.arrow_helpers import row_tuples_to_arrow

        for name in columns:
            if name not in self.columns:
                self.columns[name] = {"name": name}
        cursor_columns = {c: self.columns[c] for c in columns}
        return row_tuples_to_arrow(
            [row._data for row in rows],
            columns=cursor_columns,
            tz=backend_kwargs.get("tz", "UTC"),
        )

    def _report_clamp(self, size: int, cap: int, per_row: int, budget: int) -> None:
        log = logger.warning if self.explicit_chunk_size else logger.info
        log(
            "Table %s: chunks of %d rows, not %d%s: a row holds ~%d bytes while it is"
            " read, and the extract's budget is %d MiB",
            self.table.name,
            size,
            cap,
            " (source_config.chunk_size)" if self.explicit_chunk_size else "",
            int(per_row * HOLD_FACTOR[self.backend]),
            budget // MIB,
        )
