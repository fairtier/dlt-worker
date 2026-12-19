"""Single-page fallback: noticed per resource, reported as warning strings."""

from __future__ import annotations

import logging
import pickle
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from dlt.sources.rest_api import rest_api_source

from dlt_worker import config, paginator_fallback, rest_api_config
from dlt_worker.api_client import PipelineConfig, RunWarning
from dlt_worker.pipeline_runner import run_pipeline
from tests import rest_api_fixture_server as fixture_server


@pytest.fixture
def api() -> Iterator[fixture_server.FixtureAPI]:
    with fixture_server.serve() as api:
        api.put_order(1, "v1", updated_at=1)
        yield api


def _config(api: fixture_server.FixtureAPI, paginator: Any = None) -> dict[str, Any]:
    endpoint: dict[str, Any] = {"path": "plain"}
    if paginator is not None:
        endpoint["paginator"] = paginator
    return {
        "client": {
            "base_url": api.base_url,
            "auth": {
                "type": "api_key",
                "name": "X-API-Key",
                "api_key": {"$secret": "api_key"},
            },
        },
        "resources": [
            {"name": "plain", "endpoint": endpoint},
            {
                "name": "orders",
                "endpoint": {
                    "path": "orders",
                    "data_selector": "data",
                    "paginator": {
                        "type": "cursor",
                        "cursor_path": "data[-1].id",
                        "cursor_param": "starting_after",
                    },
                },
            },
        ],
    }


def _read(
    api: fixture_server.FixtureAPI, source_config: dict[str, Any]
) -> list[RunWarning]:
    prepared = rest_api_config.prepare(
        source_config, fixture_server.credentials(api), "append"
    )
    watch = paginator_fallback.FallbackWatch(prepared)
    with paginator_fallback.observe(watch):
        for resource in rest_api_source(prepared).resources.values():  # ty: ignore[invalid-argument-type]
            list(resource)
    return watch.warnings()


def test_a_resource_without_a_paginator_is_named(
    api: fixture_server.FixtureAPI,
) -> None:
    assert _read(api, _config(api)) == [
        RunWarning(
            code="paginator_fallback",
            message=paginator_fallback.fallback_warning("plain"),
            params={"resource": "plain"},
        )
    ]


@pytest.mark.parametrize("paginator", ["single_page", {"type": "single_page"}])
def test_an_explicit_single_page_is_not_a_fallback(
    api: fixture_server.FixtureAPI, paginator: Any
) -> None:
    assert _read(api, _config(api, paginator)) == []


def test_the_patch_is_undone(api: fixture_server.FixtureAPI) -> None:
    from dlt.sources.helpers.rest_client.client import RESTClient

    before = RESTClient.detect_paginator
    _read(api, _config(api))
    assert RESTClient.detect_paginator is before


def test_matching_by_path_template() -> None:
    watch = paginator_fallback.FallbackWatch(
        {
            "client": {"base_url": "https://api.example.com/v1/"},
            "resources": [
                "users",
                {"name": "items", "endpoint": "orders/{resources.orders.id}/items"},
                {"name": "abs", "endpoint": {"path": "https://api.example.com/x/y"}},
            ],
        }
    )
    watch.record("https://api.example.com/v1/orders/17/items?page=2")
    watch.record("https://api.example.com/v1/users/")
    watch.record("https://api.example.com/x/y")
    watch.record("https://api.example.com/v1/unknown")
    assert watch.resources == ["items", "users", "abs", "(request to /v1/unknown)"]


def test_a_run_logs_the_fallback(
    api: fixture_server.FixtureAPI,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import os

    for key in list(os.environ):
        if key.startswith(("DESTINATION__", "ICEBERG_CATALOG__")):
            monkeypatch.delenv(key)
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__BUCKET_URL", (tmp_path / "bucket").as_uri()
    )
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "state"))
    source_config = _config(api)
    source_config["resources"] = source_config["resources"][:1]
    cfg = PipelineConfig(
        id="p1",
        name="fallback",
        source_type="rest_api",
        source_config=source_config,
        source_credentials=fixture_server.credentials(api),
        dataset_name="raw",
        schedule=None,
        write_disposition="append",
        enabled=True,
    )
    with caplog.at_level(logging.WARNING, logger="dlt_worker.pipeline_runner"):
        report = run_pipeline(cfg)
    assert report.status == "success", report.error_message
    # The warning travels in the run report (to the API and the workspace
    # database) — and through the process boundary a real run crosses.
    assert report.warnings == [
        RunWarning(
            code="paginator_fallback",
            message=paginator_fallback.fallback_warning("plain"),
            params={"resource": "plain"},
        )
    ]
    assert pickle.loads(pickle.dumps(report)) == report
    assert any(
        "resource 'plain': no paginator is set" in r.getMessage()
        for r in caplog.records
    )


def test_warnings_are_scrubbed_like_error_messages(
    api: fixture_server.FixtureAPI,
) -> None:
    """Warnings leave the box: a credential value in one is masked."""
    from dlt_worker import pipeline_runner

    cfg = PipelineConfig(
        id="p1",
        name="fallback",
        source_type="rest_api",
        source_config=_config(api),
        source_credentials=fixture_server.credentials(api),
        dataset_name="raw",
        schedule=None,
        write_disposition="append",
        enabled=True,
    )
    key = fixture_server.API_KEY
    (scrubbed,) = pipeline_runner._scrubbed(
        [RunWarning(code="c", message=f"saw {key}", params={"resource": key})], cfg
    )
    assert key not in scrubbed.message
    assert key not in scrubbed.params["resource"]
    assert scrubbed.code == "c"
    assert pipeline_runner._scrubbed([], cfg) == []
