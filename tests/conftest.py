"""Shared fixtures."""

from __future__ import annotations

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
    monkeypatch.setattr(config, "DLT_STATE_DIR", str(tmp_path / "dlt-state"))
    yield
