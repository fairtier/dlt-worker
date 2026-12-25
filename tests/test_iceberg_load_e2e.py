"""The streamed Iceberg load under real dlt, on local disk.

``run_pipeline`` with real dlt and PyIceberg against Iceberg tables registered
in a SQL catalog file, as the worker's run child does it: the schema a table is
evolved with when the shape of its data changes between runs, and how many
load jobs dlt runs at once.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import dlt
import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog, load_catalog

from dlt_worker import config, iceberg_stream
from dlt_worker.api_client import PipelineConfig, PipelineRunReport
from dlt_worker.pipeline_runner import run_pipeline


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
        self, source: Any, disposition: Literal["append", "replace"] = "append"
    ) -> PipelineRunReport:
        cfg = PipelineConfig(
            id="p1",
            name="p",
            source_type="test",
            source_config={},
            source_credentials={},
            dataset_name="ds",
            schedule=None,
            write_disposition=disposition,
            enabled=True,
        )
        with patch("dlt_worker.pipeline_runner._build_source", return_value=source):
            return run_pipeline(cfg)

    def rows(self, table: str) -> list[dict[str, Any]]:
        return self.catalog.load_table(f"ds.{table}").scan().to_arrow().to_pylist()

    def required(self, table: str) -> set[str]:
        schema = self.catalog.load_table(f"ds.{table}").schema()
        return {f.name for f in schema.fields if f.required}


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
    # The worker sets these for every run. setenv first, so monkeypatch
    # records an undo even when they were not set, and they do not leak past
    # this test.
    for key in ("LOAD__WORKERS", "P__LOAD__WORKERS"):
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)
    return lake


def _ok(report: PipelineRunReport) -> None:
    assert report.status == "success", report.error_message


def rows_resource(ids: range, table: str = "orders") -> Any:
    """Python rows: dlt's normalize adds required _dlt_load_id and _dlt_id,
    as the sql_database ``sqlalchemy`` backend's do."""
    return dlt.resource(
        [{"id": i, "name": f"n{i}"} for i in ids], name=table, primary_key="id"
    )


def arrow_resource(ids: range, table: str = "orders") -> Any:
    """An Arrow table: no _dlt columns, as the ``pyarrow`` backend's."""
    data = pa.table(
        {
            "id": pa.array(list(ids), type=pa.int64()),
            "name": pa.array([f"n{i}" for i in ids]),
        }
    )
    return dlt.resource(data, name=table, primary_key="id")


def test_python_rows_into_a_table_first_loaded_from_arrow(lake: Lake) -> None:
    """The backend switch from ``pyarrow`` to ``sqlalchemy``.

    The rows bring non-null _dlt_load_id/_dlt_id that the table lacks. Evolved
    with them as they are, PyIceberg's union_by_name adds them as required
    columns, which Iceberg refuses on a table with rows: the run failed with
    ``cannot add required column: _dlt_load_id``.
    """
    _ok(lake.run(arrow_resource(range(5))))
    assert "_dlt_load_id" not in {f["name"] for f in _fields(lake)}

    _ok(lake.run(rows_resource(range(5, 8))))

    rows = lake.rows("orders")
    assert sorted(r["id"] for r in rows) == list(range(8))
    assert {r["id"] for r in rows if r["_dlt_load_id"] is not None} == {5, 6, 7}
    assert "_dlt_load_id" not in lake.required("orders")
    assert "_dlt_id" not in lake.required("orders")


def test_arrow_into_a_table_first_loaded_from_python_rows(lake: Lake) -> None:
    """The other way round: the table has _dlt columns the Arrow data lacks.
    (Were they required, as in tables dlt's older releases created, they are
    relaxed to optional: test_iceberg_stream covers that.)"""
    _ok(lake.run(rows_resource(range(5))))

    _ok(lake.run(arrow_resource(range(5, 8))))

    rows = lake.rows("orders")
    assert sorted(r["id"] for r in rows) == list(range(8))
    assert {r["id"] for r in rows if r["_dlt_load_id"] is None} == {5, 6, 7}
    assert not {"_dlt_load_id", "_dlt_id"} & lake.required("orders")


def test_a_backend_switch_back_and_forth_keeps_every_row(lake: Lake) -> None:
    _ok(lake.run(arrow_resource(range(3))))
    _ok(lake.run(rows_resource(range(3, 6))))
    _ok(lake.run(arrow_resource(range(6, 9))))
    _ok(lake.run(rows_resource(range(9, 12))))

    assert sorted(r["id"] for r in lake.rows("orders")) == list(range(12))


def _fields(lake: Lake) -> list[dict[str, Any]]:
    schema = lake.catalog.load_table("ds.orders").schema()
    return [{"name": f.name, "required": f.required} for f in schema.fields]


def test_a_run_loads_one_table_at_a_time(
    lake: Lake, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dlt's load.workers is 1 in a run, whatever the environment says.

    With dlt's default of 20, the tables of one package load side by side in
    one process: three 1M-row tables OOM-killed the worker at 640Mi.
    """
    from dlt.load import Load

    monkeypatch.setenv("LOAD__WORKERS", "20")
    # dlt looks in the pipeline's own section first.
    monkeypatch.setenv("P__LOAD__WORKERS", "20")
    seen: list[tuple[int, str]] = []
    init = Load.__init__

    def recording_init(self: Any, *args: Any, **kwargs: Any) -> None:
        init(self, *args, **kwargs)
        seen.append((self.config.workers, self.config.pool_type))

    monkeypatch.setattr(Load, "__init__", recording_init)

    @dlt.source
    def three() -> Any:
        return [arrow_resource(range(i * 10, i * 10 + 10), f"t{i}") for i in range(3)]

    _ok(lake.run(three()))

    assert seen == [(1, "none")]
    for i in range(3):
        assert len(lake.rows(f"t{i}")) == 10
