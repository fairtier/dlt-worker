"""Refuse a merge PyIceberg would turn into undeleted rows.

A merge rewrites every data file that holds a row it updates. PyIceberg reads
the old file minus the rows its delete files mark, so if it misses one of those
delete files, the deleted rows are written back as live ones, for every engine.

It does miss them on a table that was repartitioned (``ALTER TABLE ... SET
PARTITIONED BY``) and then had rows deleted by DuckDB 1.5.x. That DuckDB files
the delete under the table's current partition spec, while the data file stays
under the old one, and PyIceberg pairs the two by partition. DuckDB pairs them
by path, so the rows look deleted there until the merge. Fixed in DuckDB 2.0
(duckdb/duckdb-iceberg#1274), which doesn't repair tables written before it.

The check compares what each delete file says with what PyIceberg planned: every
live data file a position delete names has to have that delete in its scan task.
Anything that cannot be compared is refused too. Deletes PyIceberg does pair up
are left alone, so merging into a table with ordinary deletes keeps working.

iceberg-maintenance skips a table for any delete that may still apply, because
its rewrite applies none. This one is narrower because PyIceberg's merge applies
all those it finds.

Only merges need it. An append rewrites nothing and ``replace`` drops whole
files.

It also works around a PyIceberg bug that failed every merge after the source
gained a column (``_read_with_current_schema``).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from functools import wraps
from typing import TYPE_CHECKING, Any

from dlt.common.destination.exceptions import DestinationTerminalException

if TYPE_CHECKING:
    from pyiceberg.table import Table

logger = logging.getLogger(__name__)


class UnsafeMergeError(DestinationTerminalException):
    """The merge was not started, because it could bring deleted rows back."""


def install() -> None:
    """Put the check in front of every Iceberg merge dlt makes. Idempotent."""
    from dlt.common.libs import pyiceberg as dlt_pyiceberg

    original = dlt_pyiceberg.merge_iceberg_table
    if hasattr(original, "__wrapped__"):
        return

    @wraps(original)
    def merge_iceberg_table(table: Table, *args: Any, **kwargs: Any) -> None:
        # dlt evolves the schema before its first upsert, so ask before that.
        check = _checker(table)
        check()
        _prepare_each_upsert(table, check)
        original(table, *args, **kwargs)

    dlt_pyiceberg.merge_iceberg_table = merge_iceberg_table  # ty: ignore[invalid-assignment]


def _prepare_each_upsert(table: Table, check: Callable[[], None]) -> None:
    """dlt commits one upsert per 1,000 rows, and somebody can delete between
    two of them. Each is checked against the metadata it will be built on. A delete
    that lands later still fails PyIceberg's commit, and dlt starts over."""
    upsert = table.upsert

    def checked_upsert(*args: Any, **kwargs: Any) -> Any:
        check()
        _read_with_current_schema(table)
        return upsert(*args, **kwargs)

    setattr(table, "upsert", checked_upsert)  # noqa: B010


def _read_with_current_schema(table: Table) -> None:
    """Let a merge work after the source gained a column.

    PyIceberg looks up the matching rows with the schema the last snapshot was
    written with, not the one dlt just added the column to, and then fails because
    the two differ (apache/iceberg-python#2467). Every later run fails as well,
    because nothing is ever written with the new schema. This relabels the
    snapshot in memory only; a commit sends its own updates and nothing else. The
    rows already there read as NULL in the new column, as they should.
    """
    metadata = table.metadata
    current = table.current_snapshot()
    if current is None or current.schema_id == metadata.current_schema_id:
        return
    snapshots = [
        snapshot.model_copy(update={"schema_id": metadata.current_schema_id})
        if snapshot.snapshot_id == current.snapshot_id
        else snapshot
        for snapshot in metadata.snapshots
    ]
    table.metadata = metadata.model_copy(update={"snapshots": snapshots})


def _checker(table: Table) -> Callable[[], None]:
    """A check that reads the delete files again only when there are new ones."""
    from pyiceberg.manifest import ManifestContent

    passed: set[str] = set()

    def check() -> None:
        snapshot = table.current_snapshot()
        if snapshot is None:
            return
        manifests = [
            manifest
            for manifest in snapshot.manifests(table.io)
            if manifest.content != ManifestContent.DATA
        ]
        paths = {manifest.manifest_path for manifest in manifests}
        if paths <= passed:
            return
        reason = unapplied_delete(table, manifests)
        if reason:
            raise UnsafeMergeError(_message(table, reason))
        passed.update(paths)

    return check


def unapplied_delete(table: Table, delete_manifests: list[Any]) -> str | None:
    """Why PyIceberg can't be trusted with this table's deletes, or None.

    Storage errors propagate: they say nothing about the table, and dlt retries
    them.
    """
    import pyarrow.parquet as pq
    from pyiceberg.manifest import DataFileContent, FileFormat, ManifestEntryStatus

    try:
        planned = {
            task.file.file_path: {delete.file_path for delete in task.delete_files}
            for task in table.scan().plan_files()
        }
        entries = [
            entry
            for manifest in delete_manifests
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True)
        ]
    except ValueError as exc:
        # Equality deletes, or a manifest DuckDB 1.5.4 wrote with one partition
        # field named twice. PyIceberg has no narrower type for either.
        return f"its delete files cannot be read ({exc})"

    by_object = {_object(path): path for path in planned}
    for entry in entries:
        delete = entry.data_file
        name = delete.file_path.rsplit("/", 1)[-1]
        if (
            not isinstance(entry.status, ManifestEntryStatus)
            or delete.content != DataFileContent.POSITION_DELETES
            or delete.file_format != FileFormat.PARQUET
        ):
            return f"delete file {name} is of a kind that cannot be checked"
        with table.io.new_input(delete.file_path).open() as stream:
            for batch in pq.ParquetFile(stream).iter_batches(columns=["file_path"]):
                for path in batch.column(0).unique().to_pylist():
                    live = by_object.get(_object(path))
                    if live is None:
                        continue
                    # PyIceberg compares the path as it is spelled.
                    if path != live or delete.file_path not in planned[live]:
                        return f"delete file {name} would not be applied"
    return None


def _object(path: str) -> str:
    """The path without its scheme: s3:// and s3a:// name the same object."""
    return path.split("://", 1)[-1]


def _message(table: Table, reason: str) -> str:
    """What the customer reads. The repair has to be a new table: deleting and
    reinserting the rows leaves the old data files live, so the same merge would
    then bring back every row."""
    name = ".".join(table.name())
    return (
        f"Stopped before merging into {name}, because the merge could bring back"
        " rows that were deleted from it. This happens when a table's partitioning"
        " was changed and rows were then deleted or updated with SQL."
        " To fix it, rebuild the table in the SQL editor while nothing else writes"
        f" to it. 1) CREATE TABLE {name}_new AS SELECT * FROM {name}; (to keep it"
        f" partitioned, put PARTITIONED BY (...) after {name}_new)."
        f" 2) Check that {name}_new has the rows you expect."
        f" 3) DROP TABLE {name};"
        f" 4) ALTER TABLE {name}_new RENAME TO {table.name()[-1]};"
        " Then run the pipeline again: it loads the data it has waiting."
        " Deleting the rows and inserting them again does not fix it."
        f" (Detail: {reason}.)"
    )
