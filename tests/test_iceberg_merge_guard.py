"""A merge must not bring back rows somebody deleted.

These run dlt's real Iceberg merge against tables on local disk. DuckDB's delete
is written by hand in the shape DuckDB 1.5.x gives it, because PyIceberg cannot
write delete files.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import dlt
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dlt.common.libs.pyiceberg import get_iceberg_tables
from dlt.pipeline.exceptions import PipelineStepFailed
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.update import AddSnapshotUpdate, SetSnapshotRefUpdate
from pyiceberg.typedef import Record

from dlt_worker import iceberg_merge_guard, iceberg_stream
from dlt_worker.pipeline_runner import _error_text


@pytest.fixture(autouse=True)
def _patched_dlt() -> Iterator[None]:
    """What the worker does to dlt at startup, undone afterwards."""
    from dlt.common.libs import pyiceberg as dlt_pyiceberg
    from dlt.destinations.impl.filesystem.filesystem import IcebergLoadFilesystemJob

    run, merge = IcebergLoadFilesystemJob.run, dlt_pyiceberg.merge_iceberg_table
    iceberg_stream.apply()
    yield
    IcebergLoadFilesystemJob.run = run
    dlt_pyiceberg.merge_iceberg_table = merge
    iceberg_stream._original_run = None


class Pipeline:
    """An incremental pipeline loading one table, `t(id, g, s)`."""

    def __init__(self, root: Path) -> None:
        (root / "lake").mkdir()
        self.dlt = dlt.pipeline(
            "p",
            destination=dlt.destinations.filesystem(str(root / "lake")),
            dataset_name="ds",
            pipelines_dir=str(root / "state"),
        )

    def load(self, ids: range | list[int], s: str, disposition: Any = "merge") -> None:
        rows = [{"id": i, "g": i % 2, "s": s} for i in ids]
        self.dlt.run(
            rows,
            table_name="t",
            primary_key="id",
            write_disposition=disposition,
            table_format="iceberg",
        )

    @property
    def table(self) -> Table:
        return get_iceberg_tables(self.dlt, "t")["t"]

    def rows(self) -> dict[int, str]:
        """Read the way DuckDB does, which applies a delete to the path it names."""
        table = self.table
        deleted: set[tuple[str, int]] = set()
        live = []
        snapshot = table.current_snapshot()
        assert snapshot is not None
        for manifest in snapshot.manifests(table.io):
            for entry in manifest.fetch_manifest_entry(table.io):
                path = entry.data_file.file_path
                if entry.data_file.content == DataFileContent.DATA:
                    live.append(path)
                    continue
                columns = _read(table, path).to_pydict()
                deleted |= set(zip(columns["file_path"], columns["pos"], strict=True))
        found = {}
        for path in live:
            for position, row in enumerate(_read(table, path).to_pylist()):
                if (path, position) not in deleted:
                    assert row["id"] not in found, "duplicate row"
                    found[row["id"]] = row["s"]
        return found


def _read(table: Table, path: str) -> pa.Table:
    with table.io.new_input(path).open() as stream:
        return pq.read_table(stream)


@pytest.fixture
def pipeline(tmp_path: Path) -> Pipeline:
    """Ten rows loaded while the table had no partitions."""
    pipeline = Pipeline(tmp_path)
    pipeline.load(range(10), "old")
    return pipeline


def _repartition(table: Table) -> None:
    with table.update_spec() as update:
        update.add_identity("g")


def _delete(
    table: Table,
    ids: set[int],
    *,
    spell: Callable[[str], str] = lambda path: path,
    content: DataFileContent = DataFileContent.POSITION_DELETES,
    file_format: FileFormat = FileFormat.PARQUET,
) -> None:
    """Delete rows the way DuckDB 1.5.x does: filed under the current spec."""
    table.refresh()
    parent = table.current_snapshot()
    assert parent is not None
    targets = [
        (spell(task.file.file_path), position)
        for task in table.scan().plan_files()
        for position, row in enumerate(_read(table, task.file.file_path).to_pylist())
        if row["id"] in ids
    ]
    assert len(targets) == len(ids)
    snapshot_id = table.metadata.new_snapshot_id()
    sequence_number = table.metadata.next_sequence_number()
    base = f"{table.location()}/metadata/{snapshot_id}"
    path = f"{table.location()}/data/{snapshot_id}-deletes.parquet"
    with table.io.new_output(path).create() as stream:
        pq.write_table(
            pa.table(
                {
                    "file_path": [target[0] for target in targets],
                    "pos": pa.array([target[1] for target in targets], pa.int64()),
                }
            ),
            stream,
        )

    spec: PartitionSpec = table.spec()
    delete_file = DataFile.from_args(
        content=content,
        file_path=path,
        file_format=file_format,
        partition=Record(*[None] * len(spec.fields)),
        record_count=len(targets),
        file_size_in_bytes=len(table.io.new_input(path)),
    )
    delete_file.spec_id = spec.spec_id

    class DeleteManifestWriter(ManifestWriterV2):
        def content(self) -> ManifestContent:
            return ManifestContent.DELETES

    with DeleteManifestWriter(
        spec,
        table.schema(),
        table.io.new_output(f"{base}-m0.avro"),
        snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=sequence_number,
                file_sequence_number=sequence_number,
                data_file=delete_file,
            )
        )
    with write_manifest_list(
        2,
        table.io.new_output(f"{base}.avro"),
        snapshot_id,
        parent.snapshot_id,
        sequence_number,
        "null",
    ) as manifest_list:
        manifest_list.add_manifests(
            [*parent.manifests(table.io), writer.to_manifest_file()]
        )
    table.catalog.commit_table(
        table,
        (),
        (
            AddSnapshotUpdate(
                snapshot=Snapshot(
                    snapshot_id=snapshot_id,
                    parent_snapshot_id=parent.snapshot_id,
                    sequence_number=sequence_number,
                    timestamp_ms=parent.timestamp_ms + 1,
                    manifest_list=f"{base}.avro",
                    summary=Summary(Operation.DELETE),
                    schema_id=table.schema().schema_id,
                )
            ),
            SetSnapshotRefUpdate(
                ref_name="main", type="branch", snapshot_id=snapshot_id
            ),
        ),
    )
    table.refresh()


def _refused(pipeline: Pipeline, load: Callable[[], None]) -> str:
    """Run a load that must be refused, and return what the customer reads."""
    before = pipeline.rows()
    with pytest.raises(PipelineStepFailed) as failure:
        load()
    assert pipeline.rows() == before
    text = _error_text(failure.value)
    assert text.startswith("UnsafeMergeError: "), text
    return text.splitlines()[0]


@pytest.mark.parametrize("strategy", ["upsert", "insert-only"])
def test_a_merge_that_would_bring_deleted_rows_back_is_refused(
    pipeline: Pipeline, strategy: str
) -> None:
    table = pipeline.table
    _repartition(table)
    _delete(table, {1, 3})
    assert set(pipeline.rows()) == {0, 2, 4, 5, 6, 7, 8, 9}

    message = _refused(
        pipeline,
        lambda: pipeline.load(
            [5], "new", {"disposition": "merge", "strategy": strategy}
        ),
    )

    assert "ds.t" in message


def test_the_message_says_what_to_do(pipeline: Pipeline) -> None:
    table = pipeline.table
    _repartition(table)
    _delete(table, {1, 3})

    message = _refused(pipeline, lambda: pipeline.load([5], "new"))

    for step in (
        "CREATE TABLE ds.t_new AS SELECT * FROM ds.t",
        "DROP TABLE ds.t",
        "ALTER TABLE ds.t_new RENAME TO t",
    ):
        assert step in message


def test_the_refused_rows_are_loaded_once_the_table_is_repaired(
    pipeline: Pipeline,
) -> None:
    """dlt has already advanced the cursor, so a dropped load would be lost."""
    table = pipeline.table
    _repartition(table)
    _delete(table, {1, 3})
    _refused(pipeline, lambda: pipeline.load([5, 10], "new"))

    # The catalog of these tests is the directory, so empty the table instead of
    # recreating it.
    table = pipeline.table
    survivors = pa.Table.from_pylist(
        [row for row in table.scan().to_arrow().to_pylist() if row["id"] not in {1, 3}],
        schema=table.schema().as_arrow(),
    )
    table.overwrite(survivors)
    pipeline.load([11], "new")  # dlt finishes the waiting load and stops there

    assert pipeline.rows() == {
        **{i: "old" for i in (0, 2, 4, 6, 7, 8, 9)},
        **{i: "new" for i in (5, 10)},
    }


def test_a_delete_between_two_batches_of_one_merge_is_caught(
    pipeline: Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dlt commits every 1,000 rows, so a merge can meet a delete halfway."""
    _repartition(pipeline.table)
    original = Table.upsert
    upserts = 0

    def upsert(self: Table, *args: Any, **kwargs: Any) -> Any:
        nonlocal upserts
        upserts += 1
        result = original(self, *args, **kwargs)
        _delete(self, {1, 3})
        return result

    monkeypatch.setattr(Table, "upsert", upsert)
    with pytest.raises(PipelineStepFailed, match="UnsafeMergeError"):
        pipeline.load([*range(100, 1150), 5], "new")

    assert upserts == 1
    assert not {1, 3} & set(pipeline.rows())


def test_a_delete_during_the_commit_is_caught(
    pipeline: Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PyIceberg's own retry refuses to rebase onto the delete, dlt starts the merge
    again, and that is when it is checked."""
    _repartition(pipeline.table)
    commit = Table._do_commit
    raced = False

    def do_commit(self: Table, *args: Any, **kwargs: Any) -> None:
        nonlocal raced
        updates = kwargs.get("updates", args[0] if args else ())
        adds = any(isinstance(update, AddSnapshotUpdate) for update in updates)
        if adds and not raced:
            raced = True
            _delete(self.catalog.load_table(self.name()), {1, 3})
        commit(self, *args, **kwargs)

    monkeypatch.setattr(Table, "_do_commit", do_commit)
    with pytest.raises(PipelineStepFailed, match="UnsafeMergeError"):
        pipeline.load([5], "new")

    assert raced
    assert not {1, 3} & set(pipeline.rows())


def test_a_merge_still_works_when_pyiceberg_sees_the_deletes(
    pipeline: Pipeline,
) -> None:
    _delete(pipeline.table, {1, 3})

    pipeline.load([5, 10], "new")

    assert pipeline.rows() == {
        **{i: "old" for i in (0, 2, 4, 6, 7, 8, 9)},
        5: "new",
        10: "new",
    }


def test_a_merge_still_works_on_a_repartitioned_table_without_deletes(
    pipeline: Pipeline,
) -> None:
    _repartition(pipeline.table)

    pipeline.load([5], "new")

    assert pipeline.rows() == {**dict.fromkeys(range(10), "old"), 5: "new"}


def test_deletes_aimed_at_files_that_are_gone_do_not_block(pipeline: Pipeline) -> None:
    """What a full reload leaves behind: the delete files stay in the manifests."""
    table = pipeline.table
    _repartition(table)
    _delete(table, {1, 3})
    pipeline.load(range(10), "reloaded", "replace")
    assert pipeline.rows() == dict.fromkeys(range(10), "reloaded")

    pipeline.load([5], "new")

    assert pipeline.rows() == {**dict.fromkeys(range(10), "reloaded"), 5: "new"}


def test_an_append_still_works_and_keeps_the_rows_deleted(pipeline: Pipeline) -> None:
    table = pipeline.table
    _repartition(table)
    _delete(table, {1, 3})

    pipeline.load([10], "new", "append")

    assert set(pipeline.rows()) == {0, 2, 4, 5, 6, 7, 8, 9, 10}


@pytest.mark.parametrize(
    "shape",
    [
        pytest.param(
            {"content": DataFileContent.EQUALITY_DELETES}, id="equality-deletes"
        ),
        pytest.param({"file_format": FileFormat.PUFFIN}, id="deletion-vector"),
        pytest.param(
            {"spell": lambda path: path.replace("file://", "file2://")},
            id="path-spelled-differently",
        ),
    ],
)
def test_deletes_that_cannot_be_checked_are_refused(
    pipeline: Pipeline, shape: dict[str, Any]
) -> None:
    _delete(pipeline.table, {1, 3}, **shape)

    with pytest.raises(PipelineStepFailed, match="UnsafeMergeError"):
        pipeline.load([5], "new")


def test_a_storage_error_is_not_mistaken_for_a_bad_table(
    pipeline: Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It passes, so dlt has to see it as it is and retry."""
    table = pipeline.table
    _delete(table, {1, 3})

    def unreachable(*args: Any, **kwargs: Any) -> None:
        raise OSError("unreachable")

    monkeypatch.setattr(pq, "ParquetFile", unreachable)
    with pytest.raises(OSError, match="unreachable"):
        iceberg_merge_guard._checker(table)()


def test_delete_files_are_read_once_per_merge(
    pipeline: Pipeline, monkeypatch: pytest.MonkeyPatch
) -> None:
    _delete(pipeline.table, {1, 3})
    original = iceberg_merge_guard.unapplied_delete
    checks = 0

    def counted(*args: Any) -> str | None:
        nonlocal checks
        checks += 1
        return original(*args)

    monkeypatch.setattr(iceberg_merge_guard, "unapplied_delete", counted)
    pipeline.load(range(100, 3100), "new")

    assert checks == 1


def test_a_merge_works_when_the_source_gained_a_column(pipeline: Pipeline) -> None:
    """It failed on every run from then on, retries included."""
    rows = [
        {"id": 5, "g": 1, "s": "new", "c": "x"},
        {"id": 10, "g": 0, "s": "new", "c": "y"},
    ]
    pipeline.dlt.run(
        rows,
        table_name="t",
        primary_key="id",
        write_disposition="merge",
        table_format="iceberg",
    )

    found = {
        row["id"]: (row["s"], row["c"])
        for row in pipeline.table.scan().to_arrow().to_pylist()
    }
    assert found == {
        **dict.fromkeys(range(10), ("old", None)),
        5: ("new", "x"),
        10: ("new", "y"),
    }


def test_a_merge_works_when_a_column_changed_its_type(pipeline: Pipeline) -> None:
    """dlt keeps the old column and adds a second one, `g__v_text`."""
    pipeline.dlt.run(
        [{"id": 5, "g": "five", "s": "new"}],
        table_name="t",
        primary_key="id",
        write_disposition="merge",
        table_format="iceberg",
    )

    rows = {row["id"]: row for row in pipeline.table.scan().to_arrow().to_pylist()}
    assert len(rows) == 10
    assert (rows[5]["g"], rows[5]["g__v_text"]) == (None, "five")
    assert (rows[4]["g"], rows[4]["g__v_text"]) == (0, None)
