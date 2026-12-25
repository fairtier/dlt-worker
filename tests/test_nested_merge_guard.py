"""Switching a pipeline with nested data to merge.

These run ``run_pipeline`` with real dlt against Iceberg tables on local disk,
registered in a catalog file that outlives a run, as the worker's does.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from collections.abc import Callable, Iterator
from itertools import pairwise
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import dlt
import pytest
from pyiceberg.catalog import Catalog, load_catalog

from dlt_worker import config, iceberg_stream, nested_merge_guard
from dlt_worker.api_client import PipelineConfig, PipelineRunReport
from dlt_worker.pipeline_runner import run_pipeline
from tests._patching import patched_dlt

First = Literal["append", "replace"]
TABLES = ("orders", "orders__items", "orders__items__notes")


@pytest.fixture(autouse=True)
def _patched_dlt() -> Iterator[None]:
    yield from patched_dlt()


class Lake:
    def __init__(self, root: Path) -> None:
        self.catalog_config = {
            "type": "sql",
            "uri": f"sqlite:///{root / 'catalog.db'}",
            "warehouse": (root / "lake").as_uri(),
        }

    @property
    def catalog(self) -> Catalog:
        return load_catalog("default", **self.catalog_config)

    def run(
        self,
        disposition: Literal["append", "replace", "merge"],
        ids: range,
        version: str,
        *,
        name: str = "p",
        dataset: str = "ds",
        source: Any = None,
        dlt_name: str = "",
    ) -> PipelineRunReport:
        cfg = PipelineConfig(
            id="00000000-0000-4000-8000-000000000001",
            name=name,
            source_type="test",
            source_config={},
            source_credentials={},
            dataset_name=dataset,
            schedule=None,
            write_disposition=disposition,
            enabled=True,
            dlt_name=dlt_name,
        )
        with patch(
            "dlt_worker.pipeline_runner._build_source",
            return_value=source or orders(ids, version),
        ):
            return run_pipeline(cfg)

    def rows(self, dataset: str = "ds") -> dict[str, list[dict[str, Any]]]:
        return {
            name: self.catalog.load_table(f"{dataset}.{name}")
            .scan()
            .to_arrow()
            .to_pylist()
            for name in TABLES
        }

    def check(self, versions: dict[int, str], dataset: str = "ds") -> None:
        """Every order once, with exactly its own two items and their notes."""
        rows = self.rows(dataset)
        assert {row["id"]: row["version"] for row in rows["orders"]} == versions
        items = {f"{i}-{n}": version for i, version in versions.items() for n in (0, 1)}
        for table in TABLES[1:]:
            assert Counter((row["key"], row["version"]) for row in rows[table]) == (
                Counter(items.items())
            )
        for parent, child in pairwise(TABLES):
            parents = {row["_dlt_id"] for row in rows[parent]}
            assert {row["_dlt_parent_id"] for row in rows[child]} == parents

    def snapshots(self) -> dict[str, Any]:
        return {name: self.catalog.load_table(f"ds.{name}").metadata for name in TABLES}


def orders(ids: range, version: str) -> Any:
    return dlt.resource(
        [
            {
                "id": i,
                "version": version,
                "items": [
                    {
                        "key": f"{i}-{n}",
                        "version": version,
                        "notes": [{"key": f"{i}-{n}", "version": version}],
                    }
                    for n in (0, 1)
                ],
            }
            for i in ids
        ],
        name="orders",
        primary_key="id",
    )


def _ok(report: PipelineRunReport) -> None:
    assert report.status == "success", report.error_message


@pytest.fixture
def lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Lake:
    for key in list(os.environ):
        if key.startswith(("DESTINATION__", "ICEBERG_CATALOG__")):
            monkeypatch.delenv(key)
    lake = Lake(tmp_path)
    (tmp_path / "lake").mkdir()
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__BUCKET_URL", (tmp_path / "lake").as_uri()
    )
    monkeypatch.setenv("ICEBERG_CATALOG__ICEBERG_CATALOG_TYPE", "sql")
    monkeypatch.setenv(
        "ICEBERG_CATALOG__ICEBERG_CATALOG_CONFIG", json.dumps(lake.catalog_config)
    )
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "state"))
    return lake


@pytest.mark.parametrize("first", ["append", "replace"])
def test_the_switch_is_refused_before_anything_changes(
    lake: Lake, first: First
) -> None:
    _ok(lake.run(first, range(10), "old"))
    before = lake.snapshots()
    read = []

    @dlt.resource(name="orders", primary_key="id")
    def source() -> Any:
        read.append(True)
        yield from orders(range(5, 12), "new")

    report = lake.run("merge", range(0), "", source=source)

    assert report.status == "failed"
    assert "ds.orders__items, ds.orders__items__notes" in report.error_message
    assert "new pipeline" in report.error_message
    assert "_dlt" not in report.error_message
    assert not read
    assert lake.snapshots() == before
    lake.check(dict.fromkeys(range(10), "old"))


@pytest.mark.parametrize("first", ["append", "replace"])
def test_append_and_replace_still_work_after_a_refusal(
    lake: Lake, first: First
) -> None:
    _ok(lake.run(first, range(10), "old"))
    for _ in range(2):
        assert lake.run("merge", range(5, 12), "new").status == "failed"

    _ok(lake.run("append", range(10, 12), "added"))
    lake.check(dict.fromkeys(range(10), "old") | dict.fromkeys(range(10, 12), "added"))
    _ok(lake.run("replace", range(3), "reloaded"))
    lake.check(dict.fromkeys(range(3), "reloaded"))


def test_one_run_with_replace_does_not_help(lake: Lake) -> None:
    """The message says so, because it is the obvious thing to try."""
    _ok(lake.run("append", range(10), "old"))
    _ok(lake.run("replace", range(10), "old"))
    report = lake.run("merge", range(5, 12), "new")
    assert report.status == "failed"
    assert "one run with replace" in report.error_message


def test_what_the_message_recommends_works(lake: Lake) -> None:
    _ok(lake.run("append", range(10), "old"))
    assert lake.run("merge", range(5, 12), "new").status == "failed"

    _ok(lake.run("merge", range(10), "old", name="p2", dataset="ds2"))
    _ok(lake.run("merge", range(5, 12), "new", name="p2", dataset="ds2"))

    lake.check(
        dict.fromkeys(range(5), "old") | dict.fromkeys(range(5, 12), "new"), "ds2"
    )
    lake.check(dict.fromkeys(range(10), "old"))


def test_a_pipeline_without_local_state_is_refused_too(lake: Lake) -> None:
    """A new pipeline, or lost state: nothing but the catalog knows the tables."""
    _ok(lake.run("append", range(10), "old"))
    before = lake.snapshots()
    report = lake.run("merge", range(5, 12), "new", name="another")
    assert "ds.orders__items" in report.error_message
    assert lake.snapshots() == before


def test_a_waiting_append_is_loaded_and_the_merge_then_refused(lake: Lake) -> None:
    """The waiting package holds the first lists and creates the nested tables, so
    the tables have to be looked at again before the merge itself."""
    pipeline = dlt.pipeline(
        "p",
        destination="filesystem",
        dataset_name="ds",
        pipelines_dir=config.DLT_STATE_DIR,
    )
    no_lists = dlt.resource(
        [{"id": 0, "version": "old"}], name="orders", primary_key="id"
    )
    _ok(lake.run("append", range(0), "", source=no_lists))
    pipeline.extract(orders(range(1, 10), "old"), table_format="iceberg")
    pipeline.normalize()

    report = lake.run("merge", range(5, 12), "new")

    assert report.status == "failed"
    assert "ds.orders__items" in report.error_message
    assert len(lake.rows()["orders__items"]) == 18
    assert not dlt.attach("p", pipelines_dir=config.DLT_STATE_DIR).has_pending_data
    _ok(lake.run("append", range(10, 12), "added"))


@pytest.mark.parametrize("second", ["append", "replace"])
def test_a_switch_back_to_merge_is_refused(lake: Lake, second: First) -> None:
    """Merge created the tables, so they have the column merge needs."""
    _ok(lake.run("merge", range(10), "old"))
    _ok(lake.run(second, range(10, 12), "added"))
    before = lake.snapshots()

    report = lake.run("merge", range(9, 13), "new")

    assert report.status == "failed"
    assert "ds.orders__items, ds.orders__items__notes" in report.error_message
    assert lake.snapshots() == before
    _ok(lake.run("append", range(20, 22), "more"))
    _ok(lake.run("replace", range(3), "reloaded"))
    lake.check(dict.fromkeys(range(3), "reloaded"))


def test_a_rebuilt_table_is_still_refused(lake: Lake) -> None:
    """iceberg_merge_guard tells people to rebuild a table with CREATE TABLE AS,
    which keeps the rows and loses table properties and NOT NULL."""
    _ok(lake.run("merge", range(10), "old"))
    _ok(lake.run("append", range(10, 12), "added"))
    for name in TABLES:
        rows = lake.catalog.load_table(f"ds.{name}").scan().to_arrow()
        lake.catalog.drop_table(f"ds.{name}")
        lake.catalog.create_table(f"ds.{name}_new", rows.schema).append(rows)
        lake.catalog.rename_table(f"ds.{name}_new", f"ds.{name}")

    report = lake.run("merge", range(9, 13), "new")
    assert "ds.orders__items" in report.error_message


def test_a_load_that_died_midway_is_refused(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One row is committed, and every later write fails."""
    from pyiceberg.table import Transaction

    _ok(lake.run("merge", range(10), "old"))
    append, done = Transaction.append, []

    def dies(self: Transaction, *args: Any, **kwargs: Any) -> None:
        if self.table_metadata.location.endswith("orders__items"):
            if done:
                raise RuntimeError("killed")
            done.append(True)
        append(self, *args, **kwargs)

    with monkeypatch.context() as dying:
        dying.setattr(Transaction, "append", dies)
        dying.setattr(iceberg_stream, "_original_run", None)
        iceberg_stream.apply(chunk_rows=1, commit_every=1)
        assert lake.run("append", range(10, 12), "added").status == "failed"
    assert len(lake.rows()["orders__items"]) == 21

    report = lake.run("merge", range(9, 13), "new")
    assert "ds.orders__items" in report.error_message


def test_a_table_replace_left_empty_can_be_merged(lake: Lake) -> None:
    _ok(lake.run("merge", range(10), "old"))
    _ok(lake.run("append", range(10, 12), "added"))
    no_lists = dlt.resource(
        [{"id": 99, "version": "x", "items": []}], name="orders", primary_key="id"
    )
    _ok(lake.run("replace", range(0), "", source=no_lists))
    assert lake.rows()["orders__items"] == []

    _ok(lake.run("merge", range(10), "old"))
    _ok(lake.run("merge", range(5, 12), "new"))

    rows = lake.rows()
    assert [len(rows[name]) for name in TABLES] == [13, 24, 24]


def test_merging_nested_data_from_the_start_works(lake: Lake) -> None:
    _ok(lake.run("merge", range(10), "old"))
    _ok(lake.run("merge", range(5, 12), "new"))
    lake.check(dict.fromkeys(range(5), "old") | dict.fromkeys(range(5, 12), "new"))


@pytest.mark.parametrize("first", ["append", "replace"])
def test_flat_data_can_be_switched(lake: Lake, first: First) -> None:
    def flat(ids: range, version: str) -> Any:
        rows = [{"id": i, "version": version} for i in ids]
        return dlt.resource(rows, name="orders", primary_key="id")

    _ok(lake.run(first, range(0), "", source=flat(range(10), "old")))
    # Looks like a nested table of `orders`, but is one of its own.
    other = dlt.resource([{"id": 1}], name="orders__archive")
    _ok(lake.run("append", range(0), "", name="other", source=other))

    _ok(lake.run("merge", range(0), "", source=flat(range(5, 12), "new")))

    table = lake.catalog.load_table("ds.orders").scan().to_arrow()
    assert Counter(table["version"].to_pylist()) == {"old": 5, "new": 7}


def test_a_catalog_error_is_not_mistaken_for_a_safe_table(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ok(lake.run("append", range(10), "old"))
    before = lake.snapshots()

    def unreachable(*args: Any, **kwargs: Any) -> None:
        raise ConnectionError("catalog unreachable")

    with monkeypatch.context() as broken:
        broken.setattr("pyiceberg.catalog.sql.SqlCatalog.list_tables", unreachable)
        report = lake.run("merge", range(5, 12), "new")
    assert "catalog unreachable" in report.error_message
    assert lake.snapshots() == before


def test_making_the_missing_column_optional_would_duplicate_rows(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Why the switch is refused and not made to run. If this ever fails, dlt
    has learned to find the old nested rows, and the guard can go."""
    from pyiceberg.table.update.schema import UpdateSchema

    _ok(lake.run("append", range(10), "old"))
    union: Callable[..., Any] = UpdateSchema.union_by_name

    def optional(self: UpdateSchema, schema: Any, *args: Any, **kwargs: Any) -> Any:
        for index, field in enumerate(schema):
            schema = schema.set(index, field.with_nullable(True))
        return union(self, schema, *args, **kwargs)

    monkeypatch.setattr(UpdateSchema, "union_by_name", optional)
    monkeypatch.setattr(nested_merge_guard, "check", lambda *args: None)

    _ok(lake.run("merge", range(5, 12), "new"))

    rows = lake.rows()
    assert len(rows["orders"]) == 12
    assert len(rows["orders__items"]) == 34  # 24 and the 10 old ones


def test_merging_resources() -> None:
    """Which resources the guard checks: all of them when run() is given the
    pipeline's merge, only the merging ones when each keeps its own."""

    def res(name: str, disposition: Any) -> Any:
        return dlt.resource([{"id": 1}], name=name, write_disposition=disposition)

    source = [
        res("a", "append"),
        res("m", "merge"),
        res("u", {"disposition": "merge", "strategy": "upsert"}),
        res("r", "replace"),
    ]
    names = lambda rs: [r.name for r in rs]
    assert names(nested_merge_guard.merging_resources(source)) == ["m", "u"]
    assert names(nested_merge_guard.merging_resources(source, "merge")) == [
        "a",
        "m",
        "u",
        "r",
    ]
    assert nested_merge_guard.merging_resources(source, "append") == []
    assert (
        len(
            nested_merge_guard.merging_resources(
                source, {"disposition": "merge", "strategy": "upsert"}
            )
        )
        == 4
    )


# A display name is not a dlt identifier: these are what the Console accepts.


@pytest.mark.parametrize("name", ["merge-check", "Orders 2024", "merge-0.27-check"])
def test_merge_works_whatever_the_pipeline_is_called(lake: Lake, name: str) -> None:
    """A new pipeline has no schema when the guard runs. The guard made one
    named like the pipeline, which dlt refuses unless the name is a Python
    identifier, and a name with a dot is no dlt pipeline name at all."""
    _ok(lake.run("merge", range(10), "old", name=name))
    _ok(lake.run("merge", range(5, 12), "new", name=name))
    lake.check(dict.fromkeys(range(5), "old") | dict.fromkeys(range(5, 12), "new"))


def test_a_refusal_works_for_a_name_that_is_no_identifier(lake: Lake) -> None:
    _ok(lake.run("append", range(10), "old", name="orders-append"))
    before = lake.snapshots()
    report = lake.run("merge", range(5, 12), "new", name="merge-check")
    assert "ds.orders__items" in report.error_message
    assert lake.snapshots() == before


def test_a_rename_keeps_the_load_state(lake: Lake) -> None:
    """The dlt name, not the display name, is what dlt keeps the state under."""
    dlt_name = "pipeline_0123456789abcdef0123456789abcdef"
    _ok(lake.run("merge", range(10), "old", name="merge-check", dlt_name=dlt_name))
    _ok(lake.run("merge", range(5, 12), "new", name="Renamed", dlt_name=dlt_name))
    lake.check(dict.fromkeys(range(5), "old") | dict.fromkeys(range(5, 12), "new"))
    assert os.listdir(config.DLT_STATE_DIR) == [dlt_name]


def test_a_dlt_name_dlt_refuses_fails_the_run_and_says_so(lake: Lake) -> None:
    report = lake.run("append", range(3), "old", dlt_name="orders.v2")
    assert report.status == "failed"
    assert "dlt_name 'orders.v2' cannot be used" in report.error_message
