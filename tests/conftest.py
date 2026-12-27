"""Shared fixtures."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

from dlt_worker import config, main
from dlt_worker.report_outbox import ReportOutbox


@pytest.fixture(autouse=True)
def _fresh_outbox(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Every test starts with an empty in-memory outbox, and a state dir of
    its own for main.run() to open one on: an undelivered report of one
    test must not be sent again in the next."""
    monkeypatch.setattr(main, "_outbox", ReportOutbox())
    monkeypatch.setattr(main, "_served_waits", {})
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "dlt-state"))
    yield


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """``db`` tests need a real database: skipped without TEST_DATABASE_URL,
    unless REQUIRE_TEST_DATABASE says it must be there (CI's DB job), so a
    lost variable fails the job instead of passing it empty."""
    if os.environ.get("TEST_DATABASE_URL"):
        return
    if os.environ.get("REQUIRE_TEST_DATABASE"):
        raise pytest.UsageError(
            "REQUIRE_TEST_DATABASE is set but TEST_DATABASE_URL is not"
        )
    skip = pytest.mark.skip(reason="TEST_DATABASE_URL is not set")
    for item in items:
        if item.get_closest_marker("db") is not None:
            item.add_marker(skip)
