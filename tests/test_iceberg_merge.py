"""The worker's own Iceberg merge (iceberg_merge), against tables on local disk.

Most tests run dlt pipelines through the patched load path, as a machine does;
the commit and replay tests call the merge of one table directly.
"""

from __future__ import annotations

import copy
import datetime
import random
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import dlt
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dlt.common.libs.pyiceberg import get_iceberg_tables
from dlt.pipeline.exceptions import PipelineStepFailed
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException
from pyiceberg.manifest import DataFileContent
from pyiceberg.table import Table, Transaction

from dlt_worker import iceberg_merge, iceberg_stream, memory
from tests._patching import patched_dlt
from tests.test_iceberg_merge_guard import _delete, _read


@pytest.fixture(autouse=True)
def _patched_dlt() -> Iterator[None]:
    yield from patched_dlt()


@pytest.fixture
def results(monkeypatch: pytest.MonkeyPatch) -> list[iceberg_merge.TableResult]:
    """What every merge_table call of the test returned."""
    seen: list[iceberg_merge.TableResult] = []
    original = iceberg_merge.merge_table

    def merge_table(*args: Any, **kwargs: Any) -> iceberg_merge.TableResult:
        result = original(*args, **kwargs)
        seen.append(result)
        return result

    monkeypatch.setattr(iceberg_merge, "merge_table", merge_table)
    return seen


class Lake:
    def __init__(self, root: Path, name: str = "p", dataset: str = "ds") -> None:
        (root / "lake").mkdir(exist_ok=True)
        self.dlt = dlt.pipeline(
            name,
            destination=dlt.destinations.filesystem(str(root / "lake")),
            dataset_name=dataset,
            pipelines_dir=str(root / f"state-{name}"),
        )

    def merge(
        self,
        rows: Any,
        *,
        table: str = "t",
        key: Any = "id",
        strategy: str = "upsert",
        columns: Any = None,
    ) -> None:
        resource = dlt.resource(  # ty: ignore[no-matching-overload]
            rows,
            name=table,
            primary_key=key,
            write_disposition={"disposition": "merge", "strategy": strategy},
            columns=columns,
        )
        self.dlt.run(resource, table_format="iceberg")

    def table(self, name: str = "t") -> Table:
        return get_iceberg_tables(self.dlt, name)[name]

    def rows(self, name: str = "t") -> list[dict[str, Any]]:
        """PyIceberg's read, which applies the deletes it pairs."""
        return self.table(name).scan().to_arrow().to_pylist()

    def rows_by_path(self, name: str = "t") -> list[dict[str, Any]]:
        """DuckDB's read: a position delete applies to the path it names."""
        table = self.table(name)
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
        out = []
        for path in live:
            for position, row in enumerate(_read(table, path).to_pylist()):
                if (path, position) not in deleted:
                    out.append(row)
        return out

    def by_key(self, name: str = "t", key: str = "id") -> dict[Any, Any]:
        rows = self.rows(name)
        found: dict[Any, Any] = {}
        for row in rows:
            assert row[key] not in found, f"duplicate {row[key]}"
            found[row[key]] = row
        assert sorted(map(repr, rows)) == sorted(map(repr, self.rows_by_path(name)))
        return found


@pytest.fixture
def lake(tmp_path: Path) -> Lake:
    return Lake(tmp_path)


def _snapshot_summary(table: Table) -> dict[str, str]:
    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    return {
        "operation": snapshot.summary.operation.value,
        **snapshot.summary.additional_properties,
    }


# --- upsert ------------------------------------------------------------------------


def test_upsert_replaces_matched_rows_and_adds_new_ones(lake: Lake) -> None:
    lake.merge([{"id": i, "v": "old"} for i in range(100)])
    snapshots = len(lake.table().metadata.snapshots)
    lake.merge([{"id": i, "v": "new"} for i in range(50, 150)])

    rows = lake.by_key()
    assert {i: r["v"] for i, r in rows.items()} == {
        **{i: "old" for i in range(50)},
        **{i: "new" for i in range(50, 150)},
    }
    table = lake.table()
    # One commit for the merge, carrying the marker.
    assert len(table.metadata.snapshots) == snapshots + 1
    summary = _snapshot_summary(table)
    assert summary["operation"] == "overwrite"
    assert summary[iceberg_merge.MARKER].endswith(":t")


def test_the_first_merge_is_one_append(lake: Lake) -> None:
    lake.merge([{"id": i, "v": "a"} for i in range(10)])
    table = lake.table()
    assert len(table.metadata.snapshots) == 1
    assert _snapshot_summary(table)["operation"] == "append"
    assert len(lake.by_key()) == 10


def test_one_output_file_per_rewritten_file(lake: Lake) -> None:
    for start in (0, 100, 200):
        lake.merge([{"id": i, "v": "a"} for i in range(start, start + 100)])
    files_before = len(list(lake.table().scan().plan_files()))
    # Touches two of the three files.
    lake.merge([{"id": 5, "v": "b"}, {"id": 150, "v": "b"}])
    tasks = list(lake.table().scan().plan_files())
    # The two rewritten files and the package's own one.
    assert len(tasks) == files_before + 1
    assert len(lake.by_key()) == 300


def test_parity_with_dlt_upsert_on_random_data(tmp_path: Path) -> None:
    """The same random loads through dlt's own merge and through ours."""
    from dlt.destinations.impl.filesystem.filesystem import (
        FilesystemClient,
        IcebergLoadFilesystemJob,
    )

    ours = Lake(tmp_path, "ours", "ours")
    theirs = Lake(tmp_path, "theirs", "theirs")
    rng = random.Random(7)
    oracle: dict[int, dict[str, Any]] = {}
    patched = (
        IcebergLoadFilesystemJob.run,
        FilesystemClient.get_reference_followup_job_requests,
    )
    assert iceberg_stream._original_run is not None
    for round_ in range(6):
        ids = rng.sample(range(400), rng.randint(1, 150))
        rows: list[dict[str, Any]] = [
            {"id": i, "v": f"r{round_}", "n": rng.randint(0, 10**6)} for i in ids
        ]
        for i, row in zip(ids, rows, strict=True):
            oracle[i] = row
        ours.merge(rows)
        # dlt's own path for the second lake: its run and one job per table.
        setattr(IcebergLoadFilesystemJob, "run", iceberg_stream._original_run)  # noqa: B010
        setattr(  # noqa: B010
            FilesystemClient,
            "get_reference_followup_job_requests",
            getattr(patched[1], "__wrapped__"),  # noqa: B009
        )
        try:
            theirs.merge(rows)
        finally:
            setattr(IcebergLoadFilesystemJob, "run", patched[0])  # noqa: B010
            setattr(FilesystemClient, "get_reference_followup_job_requests", patched[1])  # noqa: B010

    def plain(lake: Lake) -> dict[int, tuple[str, int]]:
        return {i: (r["v"], r["n"]) for i, r in lake.by_key().items()}

    assert (
        plain(ours) == plain(theirs) == {i: (r["v"], r["n"]) for i, r in oracle.items()}
    )


def test_a_key_twice_in_the_package_is_terminal(lake: Lake) -> None:
    lake.merge([{"id": 1, "v": "a"}])
    with pytest.raises(PipelineStepFailed, match="more than once"):
        lake.merge([{"id": 2, "v": "b"}, {"id": 2, "v": "c"}])
    assert {i: r["v"] for i, r in lake.by_key().items()} == {1: "a"}


def test_existing_position_deletes_stay_applied(lake: Lake) -> None:
    """The rewrite drops the rows a DuckDB DELETE removed, not only the matched."""
    lake.merge([{"id": i, "v": "old"} for i in range(20)])
    _delete(lake.table(), {1, 3, 15})
    lake.merge([{"id": 3, "v": "back"}, {"id": 5, "v": "new"}, {"id": 30, "v": "new"}])

    rows = {i: r["v"] for i, r in lake.by_key().items()}
    assert 1 not in rows and 15 not in rows
    assert rows[3] == "back" and rows[5] == "new" and rows[30] == "new"
    assert len(rows) == 20 - 3 + 2


def test_insert_only_does_not_count_a_deleted_row_as_present(lake: Lake) -> None:
    lake.merge([{"id": i, "v": "old"} for i in range(5)], strategy="insert-only")
    _delete(lake.table(), {2})
    lake.merge(
        [{"id": 2, "v": "new"}, {"id": 3, "v": "new"}, {"id": 9, "v": "new"}],
        strategy="insert-only",
    )
    assert {i: r["v"] for i, r in lake.by_key().items()} == {
        0: "old",
        1: "old",
        2: "new",
        3: "old",
        4: "old",
        9: "new",
    }


def test_insert_only_keeps_what_the_table_has(lake: Lake) -> None:
    lake.merge([{"id": i, "v": "old"} for i in range(10)], strategy="insert-only")
    files = {t.file.file_path for t in lake.table().scan().plan_files()}
    lake.merge([{"id": i, "v": "new"} for i in range(5, 15)], strategy="insert-only")
    rows = {i: r["v"] for i, r in lake.by_key().items()}
    assert rows == {
        **{i: "old" for i in range(10)},
        **{i: "new" for i in range(10, 15)},
    }
    # Nothing rewritten: the old file is still live.
    assert files <= {t.file.file_path for t in lake.table().scan().plan_files()}


# --- keys --------------------------------------------------------------------------


@pytest.mark.parametrize(
    "key,make",
    [
        ("id", lambda i: {"id": i}),
        ("code", lambda i: {"code": f"k{i:05d}" + "x" * (i % 7)}),
        (["a", "b"], lambda i: {"a": i % 13, "b": f"s{i}"}),
        (
            "d",
            lambda i: {"d": datetime.date(2000, 1, 1) + datetime.timedelta(days=i)},
        ),
        (
            ["d", "s"],
            lambda i: {
                "d": datetime.date(2000, 1, 1) + datetime.timedelta(days=i % 11),
                "s": f"s{i}",
            },
        ),
    ],
)
def test_forced_key_ranges_give_the_same_result(
    lake: Lake,
    monkeypatch: pytest.MonkeyPatch,
    results: list[iceberg_merge.TableResult],
    key: Any,
    make: Any,
) -> None:
    lake.merge([{**make(i), "v": "old"} for i in range(2000)], key=key)
    monkeypatch.setattr(iceberg_merge, "key_budget", lambda: 2_000)
    lake.merge([{**make(i), "v": "new"} for i in range(1500, 2500)], key=key)

    assert results[-1].passes > 1
    assert results[-1].matched == 500
    rows = lake.rows()
    assert len(rows) == 2500
    assert sum(r["v"] == "new" for r in rows) == 1000
    keys = [key] if isinstance(key, str) else key
    assert len({tuple(r[k] for k in keys) for r in rows}) == 2500


def test_key_ranges_skip_files_whose_bounds_do_not_overlap(
    lake: Lake,
    monkeypatch: pytest.MonkeyPatch,
    results: list[iceberg_merge.TableResult],
) -> None:
    for start in range(0, 1000, 100):
        lake.merge([{"id": i, "v": "a"} for i in range(start, start + 100)])
    # 100 keys of 8 bytes, 100 bytes a pass.
    monkeypatch.setattr(iceberg_merge, "key_budget", lambda: 100)
    lake.merge([{"id": i, "v": "b"} for i in range(0, 1000, 10)])
    result = results[-1]
    assert result.passes >= 6
    # Each range overlaps one or two of the ten files, not all ten.
    assert result.files_probed <= 2 * result.passes
    assert sum(r["v"] == "b" for r in lake.rows()) == 100


def test_key_codec_is_exact_and_keeps_order() -> None:
    rng = random.Random(3)
    values = [
        (
            rng.randint(-(2**40), 2**40),
            "".join(rng.choices("ab\0z", k=rng.randint(0, 5))),
        )
        for _ in range(3000)
    ]
    values += [(0, ""), (0, "\0"), (0, "a"), (0, "a\0"), (-1, "a"), (1, "")]
    types = [pa.int64(), pa.string()]
    width = max(len(s.encode()) for _, s in values)
    codec = iceberg_merge.KeyCodec(types, [0, width])
    encoded, valid = codec.encode(
        [pa.array([v[0] for v in values]), pa.array([v[1] for v in values])]
    )
    assert valid.all()
    order = sorted(
        range(len(values)), key=lambda i: (values[i][0], values[i][1].encode())
    )
    assert [encoded[i] for i in order] == sorted(encoded)
    assert len(set(encoded)) == len(set(values))


def test_key_codec_never_matches_a_value_longer_than_the_package() -> None:
    codec = iceberg_merge.KeyCodec([pa.string()], [3])
    package, _ = codec.encode([pa.array(["abc", "ab"])])
    file, _ = codec.encode([pa.array(["abcd", "abc\0", "ab"])])
    assert not np.isin(file[:2], package).any()
    assert np.isin(file[2:], package).all()


@pytest.mark.parametrize(
    "array",
    [
        pa.array([3, -1, 2**62, None], pa.int64()),
        pa.array([3, 1, 2**63 + 5, None], pa.uint64()),
        pa.array([1.5, -0.0, 0.0, -2.5, None], pa.float64()),
        pa.array(["2.10", "-3.00", "0.00", None], pa.string()).cast(
            pa.decimal128(12, 2)
        ),
        pa.array([b"abcd", b"abce", None], pa.binary(4)),
        pa.array([True, False, None]),
        pa.array([datetime.date(2001, 1, 2), datetime.date(1969, 5, 1), None]),
        pa.array([datetime.time(1, 2), datetime.time(0, 0, 1), None], pa.time32("s")),
    ],
)
def test_key_codec_types(array: pa.Array) -> None:
    codec = iceberg_merge.KeyCodec([array.type, pa.int8()], [0, 0])
    second = pa.array([0] * len(array), pa.int8())
    encoded, valid = codec.encode([array, second])
    assert valid.tolist() == [v is not None for v in array.to_pylist()]
    live = [i for i, v in enumerate(array.to_pylist()) if v is not None]
    by_value = sorted(live, key=lambda i: array[i].as_py())
    by_code = sorted(live, key=lambda i: encoded[i])
    assert [array[i].as_py() for i in by_value] == [array[i].as_py() for i in by_code]
    # A slice encodes the same as the whole.
    sliced, _ = codec.encode([array.slice(1), second.slice(1)])
    assert list(sliced) == list(encoded[1:])


# --- nested tables -------------------------------------------------------------------


def _orders(spec: dict[int, list[str]], version: str) -> list[dict[str, Any]]:
    return [
        {
            "id": i,
            "v": version,
            "items": [{"k": k, "notes": [{"n": f"{k}!"}]} for k in keys],
        }
        for i, keys in spec.items()
    ]


def _items(lake: Lake) -> dict[int, list[str]]:
    orders = {r["_dlt_id"]: r["id"] for r in lake.rows()}
    out: dict[int, list[str]] = {}
    for row in lake.rows("t__items"):
        out.setdefault(orders[row["_dlt_root_id"]], []).append(row["k"])
    return {i: sorted(ks) for i, ks in out.items()}


def test_a_shrinking_or_emptied_list_loses_its_old_entries(lake: Lake) -> None:
    lake.merge(_orders({1: ["a", "b", "c"], 2: ["d", "e"], 3: ["f"]}, "1"))
    lake.merge(_orders({1: ["a"], 2: []}, "2"))

    assert _items(lake) == {1: ["a"], 3: ["f"]}
    notes = sorted(r["n"] for r in lake.rows("t__items__notes"))
    assert notes == ["a!", "f!"]
    assert {i: r["v"] for i, r in lake.by_key().items()} == {1: "2", 2: "2", 3: "1"}


def test_a_package_whose_lists_are_all_empty_still_deletes_children(
    lake: Lake,
) -> None:
    """No child rows in the package, so dlt alone would start no job for the
    nested tables (the follow-up patch)."""
    lake.merge(_orders({1: ["a", "b"], 2: ["c"]}, "1"))
    lake.merge(_orders({1: [], 2: []}, "2"))
    assert _items(lake) == {}
    assert lake.rows("t__items__notes") == []


def test_hard_delete_removes_the_row_and_its_children(lake: Lake) -> None:
    columns = {"deleted": {"data_type": "bool", "hard_delete": True}}
    rows = [
        {**r, "deleted": False} for r in _orders({1: ["a"], 2: ["b"], 3: ["c"]}, "1")
    ]
    lake.merge(rows, columns=columns)
    change = _orders({2: ["x"], 3: ["y"]}, "2")
    change[0]["deleted"] = True
    change[1]["deleted"] = False
    lake.merge(change, columns=columns)

    assert sorted(lake.by_key()) == [1, 3]
    assert _items(lake) == {1: ["a"], 3: ["y"]}
    assert sorted(r["n"] for r in lake.rows("t__items__notes")) == ["a!", "y!"]


def test_insert_only_nested_adds_only_new_children(lake: Lake) -> None:
    lake.merge(_orders({1: ["a"]}, "1"), strategy="insert-only")
    lake.merge(_orders({1: ["b"], 2: ["c"]}, "2"), strategy="insert-only")
    assert {i: r["v"] for i, r in lake.by_key().items()} == {1: "1", 2: "2"}
    # As dlt: a matched root keeps its row; its children are matched on
    # _dlt_id, which follows from the root key and the position in the list.
    assert _items(lake) == {1: ["a"], 2: ["c"]}


# --- schemas --------------------------------------------------------------------------


def test_merge_brings_dlt_columns_into_an_arrow_first_table(lake: Lake) -> None:
    """An Arrow-native first load has no _dlt_load_id/_dlt_id; a later merge
    of rows that have them adds them as optional columns."""
    lake.merge(pa.table({"id": pa.array([1, 2], pa.int64()), "v": ["a", "b"]}))
    assert "_dlt_id" not in lake.table().schema().column_names
    lake.merge([{"id": 2, "v": "c"}, {"id": 3, "v": "d"}])
    table = lake.table()
    assert not table.schema().find_field("_dlt_id").required
    assert {i: r["v"] for i, r in lake.by_key().items()} == {1: "a", 2: "c", 3: "d"}


def test_merge_into_a_table_that_gained_a_column(lake: Lake) -> None:
    lake.merge([{"id": 1, "v": "a"}, {"id": 2, "v": "b"}])
    lake.merge([{"id": 2, "v": "c", "extra": 5}])
    rows = lake.by_key()
    assert rows[1]["extra"] is None and rows[2]["extra"] == 5


# --- one table, directly: replay and commits -------------------------------------------


class Direct:
    """One Iceberg table and a package file, without dlt."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.catalog = SqlCatalog(
            "c", uri=f"sqlite:///{root / 'c.db'}", warehouse=root.as_uri()
        )
        self.catalog.create_namespace("ns")
        self.table = self.catalog.create_table(
            "ns.t", schema=pa.schema([("id", pa.int64()), ("v", pa.string())])
        )
        self.table.append(
            pa.table({"id": pa.array(range(10), pa.int64()), "v": ["a"] * 10})
        )
        path = root / "package.parquet"
        pq.write_table(
            pa.table({"id": pa.array([3, 20], pa.int64()), "v": ["b", "b"]}), path
        )
        package = iceberg_merge._Package([str(path)])
        self.plan = iceberg_merge.TablePlan(
            name="t",
            package=package,
            index_package=package,
            index_columns=["id"],
            probe_columns=["id"],
            unique=True,
            insert_only=False,
        )

    def open(self) -> Table:
        return self.catalog.load_table("ns.t")

    def merge(self, marker: str = "load1:t") -> iceberg_merge.TableResult:
        return iceberg_merge.merge_table(
            self.plan, self.open, marker, credential_refresh=0
        )

    def values(self) -> dict[int, str]:
        rows = self.open().scan().to_arrow().to_pylist()
        return {r["id"]: r["v"] for r in rows}

    def data_files(self) -> set[str]:
        return {p.name for p in self.root.rglob("*.parquet") if p.parent.name == "data"}


@pytest.fixture
def direct(tmp_path: Path) -> Direct:
    return Direct(tmp_path)


def test_a_replayed_merge_skips_the_table(direct: Direct) -> None:
    first = direct.merge()
    assert first.skipped is None and first.matched == 1
    snapshots = len(direct.open().metadata.snapshots)
    again = direct.merge()
    assert again.skipped and "earlier attempt" in again.skipped
    assert len(direct.open().metadata.snapshots) == snapshots
    assert direct.values() == {**{i: "a" for i in range(10)}, 3: "b", 20: "b"}


def test_a_refused_commit_deletes_what_it_wrote_and_is_transient(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = direct.data_files()

    def refuse(self: Transaction) -> Table:
        raise CommitFailedException("requirement failed")

    monkeypatch.setattr(Transaction, "commit_transaction", refuse)
    with pytest.raises(iceberg_merge.MergeConflict):
        direct.merge()
    assert direct.data_files() == before
    assert direct.values() == {i: "a" for i in range(10)}


def test_an_unknown_commit_keeps_what_it_wrote(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = direct.data_files()

    def unknown(self: Transaction) -> Table:
        raise CommitStateUnknownException("504")

    monkeypatch.setattr(Transaction, "commit_transaction", unknown)
    with pytest.raises(iceberg_merge.MergeConflict, match="may or may not"):
        direct.merge()
    assert len(direct.data_files() - before) == 2  # the rewrite and the package


def test_an_unknown_commit_that_landed_is_success(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Transaction.commit_transaction

    def landed_then_lost(self: Transaction) -> Table:
        original(self)
        raise CommitStateUnknownException("504 after the write")

    monkeypatch.setattr(Transaction, "commit_transaction", landed_then_lost)
    direct.merge()
    assert direct.values()[3] == "b"


def test_an_unexpected_error_after_the_commit_landed_keeps_the_files(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The catalog took the commit, reading its answer failed: whatever the
    exception, the files the table now points at stay."""
    import requests

    original = Transaction.commit_transaction
    calls = 0

    def landed_then_garbled(self: Transaction) -> Table:
        nonlocal calls
        calls += 1
        original(self)
        raise requests.exceptions.ChunkedEncodingError("response ended early")

    monkeypatch.setattr(Transaction, "commit_transaction", landed_then_garbled)
    direct.merge()
    assert calls == 1
    assert direct.values() == {**{i: "a" for i in range(10)}, 3: "b", 20: "b"}


def test_an_unexpected_error_that_did_not_land_keeps_the_files(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = direct.data_files()

    def garbled(self: Transaction) -> Table:
        raise ValueError("unparseable response")

    monkeypatch.setattr(Transaction, "commit_transaction", garbled)
    with pytest.raises(iceberg_merge.MergeConflict, match="may or may not"):
        direct.merge()
    assert len(direct.data_files() - before) == 2
    assert direct.values() == {i: "a" for i in range(10)}


def test_a_refusal_after_a_lost_first_attempt_that_landed_is_success(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Attempt one lands but its connection resets; attempt two is refused
    (the table moved, by attempt one). Its files are the table's: success."""
    import requests

    original = Transaction.commit_transaction
    calls = 0

    def reset_then_refused(self: Transaction) -> Table:
        nonlocal calls
        calls += 1
        if calls == 1:
            original(self)
            raise requests.exceptions.ConnectionError("connection reset")
        raise CommitFailedException("requirement failed")

    # Attempt two must reach the catalog with the stale base: no re-check.
    opened = 0
    real_open = direct.open
    base_table = real_open()

    def open_stale() -> Table:
        nonlocal opened
        opened += 1
        # A commit replaces its table's metadata: hand out copies.
        stale = opened == 1 or calls == 1 and opened == 2
        return copy.copy(base_table) if stale else real_open()

    monkeypatch.setattr(Transaction, "commit_transaction", reset_then_refused)
    monkeypatch.setattr(iceberg_merge.time, "sleep", lambda s: None)
    replaced = [t.file for t in base_table.scan().plan_files()]
    writer = iceberg_merge.Writer(iceberg_merge._Held(real_open, "t", 0))
    out = writer.output()
    out.write(pa.table({"id": pa.array([1], pa.int64()), "v": ["z"]}))
    out.close()
    iceberg_merge.commit(
        open_stale,
        "t",
        iceberg_merge._snapshot_id(base_table),
        replaced,
        writer,
        "m",
    )
    assert calls == 2
    assert direct.values() == {1: "z"}


def test_a_refusal_with_the_table_unmoved_keeps_the_files(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refused while the head is still the base: an earlier attempt of ours
    may still be in flight, so nothing is deleted."""
    import requests

    before = direct.data_files()
    calls = 0

    def reset_then_refused(self: Transaction) -> Table:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise requests.exceptions.ConnectionError("connection reset")
        raise CommitFailedException("requirement failed")

    monkeypatch.setattr(Transaction, "commit_transaction", reset_then_refused)
    monkeypatch.setattr(iceberg_merge.time, "sleep", lambda s: None)
    with pytest.raises(iceberg_merge.MergeConflict):
        direct.merge()
    assert len(direct.data_files() - before) == 2


def test_an_interrupt_in_the_backoff_keeps_a_landed_commit(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Attempt one lands but times out; the worker is interrupted while it
    waits to retry. The files the table now points at must stay."""
    import requests

    original = Transaction.commit_transaction

    def landed_then_timeout(self: Transaction) -> Table:
        original(self)
        raise requests.exceptions.Timeout("read timed out")

    def interrupted(seconds: float) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(Transaction, "commit_transaction", landed_then_timeout)
    monkeypatch.setattr(iceberg_merge, "commit", _commit_sleeping_with(interrupted))
    with pytest.raises(KeyboardInterrupt):
        direct.merge()
    assert direct.values() == {**{i: "a" for i in range(10)}, 3: "b", 20: "b"}


def test_an_interrupt_while_checking_an_unknown_commit_keeps_the_files(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = Transaction.commit_transaction
    landed = iceberg_merge.landed

    def landed_then_unknown(self: Transaction) -> Table:
        original(self)
        raise CommitStateUnknownException("504 after the write")

    def interrupted(*args: Any) -> bool:
        raise KeyboardInterrupt

    monkeypatch.setattr(Transaction, "commit_transaction", landed_then_unknown)
    # The replay check before the merge must still work.
    calls = 0

    def landed_once(*args: Any) -> bool:
        nonlocal calls
        calls += 1
        return landed(*args) if calls == 1 else interrupted()

    monkeypatch.setattr(iceberg_merge, "landed", landed_once)
    with pytest.raises(KeyboardInterrupt):
        direct.merge()
    monkeypatch.setattr(iceberg_merge, "landed", landed)
    assert direct.values() == {**{i: "a" for i in range(10)}, 3: "b", 20: "b"}


def _commit_sleeping_with(sleep: Any) -> Any:
    original = iceberg_merge.commit

    def commit(*args: Any, **kwargs: Any) -> None:
        return original(*args, **kwargs, sleep=sleep)

    return commit


def test_wide_keys_are_encoded_in_smaller_batches(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    narrow = iceberg_merge.KeyCodec([pa.int64()], [0])
    wide = iceberg_merge.KeyCodec([pa.string()], [2048])
    assert narrow.batch_rows == iceberg_merge.READ_ROWS
    assert wide.batch_rows * 3 * wide.item_bytes <= iceberg_merge.READ_BYTES
    # The index and the probe read with it.
    monkeypatch.setattr(iceberg_merge.KeyCodec, "batch_rows", property(lambda c: 3))
    probe_rows: list[int] = []
    package_rows: list[int] = []
    stream = iceberg_merge.stream_file
    batches = iceberg_merge._Package.batches

    def spy_stream(
        table: Any, task: Any, projected: Any, deleted: Any, rows: int = 0
    ) -> Any:
        probe_rows.append(rows)
        return (
            stream(table, task, projected, deleted, rows)
            if rows
            else stream(table, task, projected, deleted)
        )

    def spy_batches(
        self: Any, columns: Any = None, rows: int = iceberg_merge.READ_ROWS
    ) -> Any:
        package_rows.append(rows)
        return batches(self, columns, rows)

    monkeypatch.setattr(iceberg_merge, "stream_file", spy_stream)
    monkeypatch.setattr(iceberg_merge._Package, "batches", spy_batches)
    direct.merge()
    assert 3 in probe_rows and 3 in package_rows
    assert direct.values()[3] == "b"


def test_an_unreachable_catalog_is_retried(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    import requests

    original = Transaction.commit_transaction
    calls = 0

    def flaky(self: Transaction) -> Table:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise requests.exceptions.ConnectionError("refused")
        return original(self)

    monkeypatch.setattr(Transaction, "commit_transaction", flaky)
    monkeypatch.setattr(iceberg_merge.time, "sleep", lambda s: None)
    direct.merge()
    assert calls == 2
    assert direct.values()[20] == "b"


def test_a_table_that_moved_is_a_conflict(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = direct.data_files()
    original = iceberg_merge.commit

    def moved(*args: Any, **kwargs: Any) -> None:
        direct.open().append(pa.table({"id": pa.array([99], pa.int64()), "v": ["x"]}))
        return original(*args, **kwargs)

    monkeypatch.setattr(iceberg_merge, "commit", moved)
    with pytest.raises(iceberg_merge.MergeConflict, match="changed while merging"):
        direct.merge()
    # Only the concurrent append's file is new.
    assert len(direct.data_files() - before) == 1
    assert direct.values()[3] == "a"


def test_a_conflict_is_transient_for_dlt() -> None:
    from dlt.common.destination.exceptions import DestinationTransientException

    assert issubclass(iceberg_merge.MergeConflict, DestinationTransientException)
    assert not issubclass(iceberg_merge.MergeConflict, AssertionError)


def test_credentials_are_refreshed_at_file_boundaries(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened = 0
    original = direct.open

    def counting() -> Table:
        nonlocal opened
        opened += 1
        return original()

    clock = iter(range(0, 10**6, 1000))
    monkeypatch.setattr(iceberg_merge.time, "monotonic", lambda: next(clock))
    iceberg_merge.merge_table(direct.plan, counting, "m:t", credential_refresh=1)
    # The first open, at least one refresh, and the commit's fresh load.
    assert opened >= 3
    assert direct.values()[3] == "b"


def test_a_failure_mid_merge_leaves_the_table_and_no_files(
    direct: Direct, monkeypatch: pytest.MonkeyPatch
) -> None:
    before = direct.data_files()

    def boom(*args: Any, **kwargs: Any) -> Any:
        raise OSError("disk gone")

    monkeypatch.setattr(iceberg_merge, "_conform", boom)
    with pytest.raises(OSError):
        direct.merge()
    assert direct.data_files() == before
    assert direct.values() == {i: "a" for i in range(10)}


def test_key_budget_uses_cgroup_anon(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "memory.max").write_text(f"{640 * iceberg_merge.MIB}\n")
    (tmp_path / "memory.stat").write_text(
        f"anon {200 * iceberg_merge.MIB}\nfile {300 * iceberg_merge.MIB}\n"
    )
    monkeypatch.setattr(memory, "CGROUP", tmp_path)
    expected = (640 - 200 - 240 - 65) * iceberg_merge.MIB / 3.5
    assert iceberg_merge.key_budget() == int(expected)
    (tmp_path / "memory.stat").write_text(f"anon {600 * iceberg_merge.MIB}\n")
    assert iceberg_merge.key_budget() == iceberg_merge.MIN_PASS_BYTES
    (tmp_path / "memory.max").write_text("max\n")
    monkeypatch.setenv(iceberg_merge.NO_CGROUP_BUDGET_ENV, "8")
    assert iceberg_merge.key_budget() == 8 * iceberg_merge.MIB
