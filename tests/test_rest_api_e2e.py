"""A rest_api pipeline end to end: a local HTTP API into Iceberg tables.

``run_pipeline`` with real dlt, against ``rest_api_fixture_server`` and Iceberg
tables on local disk registered in a SQL catalog file, as the worker's are
(the same harness as test_nested_merge_guard). Covers: an X-API-Key header
from a ``$secret``, cursor pagination, a child resource bound by
``{resources.orders.id}``, a merging resource and an appending one that both
have nested lists, an incremental second run, and a wrong key.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from pyiceberg.catalog import load_catalog

from dlt_worker import config, iceberg_stream, nested_merge_guard
from dlt_worker.api_client import PipelineConfig, PipelineRunReport
from dlt_worker.pipeline_runner import run_pipeline
from tests import rest_api_fixture_server as fixture_server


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


@pytest.fixture
def catalog_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    for key in list(os.environ):
        if key.startswith(("DESTINATION__", "ICEBERG_CATALOG__")):
            monkeypatch.delenv(key)
    catalog = {
        "type": "sql",
        "uri": f"sqlite:///{tmp_path / 'catalog.db'}",
        "warehouse": (tmp_path / "lake").as_uri(),
    }
    (tmp_path / "lake").mkdir()
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__BUCKET_URL", (tmp_path / "lake").as_uri()
    )
    monkeypatch.setenv("ICEBERG_CATALOG__ICEBERG_CATALOG_TYPE", "sql")
    monkeypatch.setenv("ICEBERG_CATALOG__ICEBERG_CATALOG_CONFIG", json.dumps(catalog))
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "state"))
    return catalog


@pytest.fixture
def api() -> Iterator[fixture_server.FixtureAPI]:
    with fixture_server.serve() as api:
        yield api


def _run(
    api: fixture_server.FixtureAPI, key: str = fixture_server.API_KEY
) -> PipelineRunReport:
    return run_pipeline(
        PipelineConfig(
            id="p1",
            name="shop",
            source_type="rest_api",
            source_config=fixture_server.config(api),
            source_credentials=fixture_server.credentials(api, key),
            dataset_name="shop",
            schedule=None,
            write_disposition="merge",
            merge_strategy="upsert",
            enabled=True,
        )
    )


def _rows(catalog: dict[str, Any], table: str) -> list[dict[str, Any]]:
    return (
        load_catalog("default", **catalog)
        .load_table(f"shop.{table}")
        .scan()
        .to_arrow()
        .to_pylist()
    )


def test_a_rest_api_pipeline_end_to_end(
    api: fixture_server.FixtureAPI,
    catalog_config: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    checked: list[list[str]] = []
    check = nested_merge_guard.check

    def spy(pipeline: Any, resources: list[Any]) -> None:
        checked.append(sorted(r.name for r in resources))
        check(pipeline, resources)

    monkeypatch.setattr(nested_merge_guard, "check", spy)

    for i in range(1, 6):
        api.put_order(i, "v1", updated_at=i)
    first = _run(api)
    assert first.status == "success", first.error_message

    # Paged by cursor: 5 orders, 2 per page.
    order_pages = [r for r in api.requests if r.startswith("/orders?")]
    assert len(order_pages) == 3
    assert any("starting_after=4" in r for r in order_pages)
    # The child read each parent's items.
    assert {r for r in api.requests if r.endswith("/items")} == {
        f"/orders/{i}/items" for i in range(1, 6)
    }

    assert sorted(r["id"] for r in _rows(catalog_config, "orders")) == [1, 2, 3, 4, 5]
    assert len(_rows(catalog_config, "orders__lines")) == 10
    assert len(_rows(catalog_config, "order_items")) == 10
    assert len(_rows(catalog_config, "order_items__tags")) == 20

    # Second run: order 2 changed, order 6 is new. Incremental asks only for
    # what changed since the last cursor value.
    api.requests.clear()
    api.put_order(2, "v2", updated_at=10)
    api.put_order(6, "v1", updated_at=11)
    second = _run(api)
    assert second.status == "success", second.error_message
    assert all("updated_since=5" in r for r in api.requests if r.startswith("/orders?"))

    orders = {r["id"]: r["version"] for r in _rows(catalog_config, "orders")}
    assert orders == {1: "v1", 2: "v2", 3: "v1", 4: "v1", 5: "v1", 6: "v1"}
    # Merge replaced order 2's nested lines rather than adding to them.
    lines = Counter(
        (r["sku"], r["version"]) for r in _rows(catalog_config, "orders__lines")
    )
    assert lines[("2-0", "v2")] == 1
    assert lines[("2-0", "v1")] == 0
    assert sum(lines.values()) == 12
    # order_items appends: order 2's and order 6's items are added again.
    assert len(_rows(catalog_config, "order_items")) == 14

    # The guard ran for the merging resource only, on both runs. Had it
    # checked order_items, whose nested tags append filled, the second run
    # would have been refused.
    assert checked == [["orders"], ["orders"]]


def test_a_wrong_key_fails_the_run_and_the_key_is_scrubbed(
    api: fixture_server.FixtureAPI, catalog_config: dict[str, Any]
) -> None:
    api.put_order(1, "v1", updated_at=1)
    wrong = "wrong-key-that-leaks-9137"
    report = _run(api, key=wrong)
    assert report.status == "failed"
    assert "401" in report.error_message
    assert wrong not in report.error_message
    # origins are not scrubbed: the address the run failed on stays readable.
    assert "127.0.0.1" in report.error_message


def test_a_fallback_warning_crosses_the_process_boundary(
    api: fixture_server.FixtureAPI,
    catalog_config: dict[str, Any],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A real run child (spawned, as the worker runs every pipeline): a
    resource with no paginator over a bare list falls back to one page, and
    the warning comes back in the run report the parent gets."""
    from dlt_worker.api_client import RunWarning
    from dlt_worker.paginator_fallback import fallback_warning
    from dlt_worker.run_isolation import run_pipeline_isolated

    # What the spawned child's config.load() requires; nothing here is
    # reached (the destination and catalog are the local ones set above).
    for key, value in {
        "CUSTOMER_SLUG": "test",
        "LAKEKEEPER_URL": "http://127.0.0.1:9",
        "FAIRTIER_API_URL": "http://127.0.0.1:9",
        "PIPELINES_DIR": str(tmp_path / "pipelines"),
        "DLT_STATE_DIR": str(tmp_path / "state"),
        "AWS_ACCESS_KEY_ID": "unused",
        "AWS_SECRET_ACCESS_KEY": "unused",
        "AWS_ENDPOINT_URL": "http://127.0.0.1:9",
        "AWS_REGION": "unused",
        "S3_BUCKET": "unused",
        "WORKSPACE_DB_URL": "",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", True)

    source_config = fixture_server.config(api)
    source_config["client"].pop("paginator")
    source_config["resources"] = [{"name": "plain", "endpoint": {"path": "plain"}}]
    report = run_pipeline_isolated(
        PipelineConfig(
            id="p2",
            name="plain",
            source_type="rest_api",
            source_config=source_config,
            source_credentials=fixture_server.credentials(api),
            dataset_name="shop",
            schedule=None,
            write_disposition="append",
            enabled=True,
        )
    )
    assert report.status == "success", report.error_message
    assert report.rows_loaded == 2
    assert report.warnings == [
        RunWarning(
            code="paginator_fallback",
            message=fallback_warning("plain"),
            params={"resource": "plain"},
        )
    ]
