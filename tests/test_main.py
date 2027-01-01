"""Tests for main module: scheduling logic and retry."""

from __future__ import annotations

import json
import logging
import threading
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from dlt_worker import config, main, report_outbox, telemetry, workspace_db
from dlt_worker.api_client import (
    PipelineConfig,
    PipelineRunReport,
    PipelineTrigger,
    ReportResult,
    TransformationConfig,
    TransformationRunReport,
    WorkflowRunReport,
)
from dlt_worker.main import _should_run
from dlt_worker.scheduler_state import SchedulerState

# Pipeline ids: workspace-api writes UUIDs only, and the worker skips a
# definition file whose id is not one.
P0 = "00000000-0000-4000-8000-000000000000"
P1 = "00000000-0000-4000-8000-000000000001"
P2 = "00000000-0000-4000-8000-000000000002"


def _make_config(**overrides: Any) -> PipelineConfig:
    defaults: dict[str, Any] = {
        "id": P1,
        "name": "test-pipeline",
        "source_type": "sql_database",
        "source_config": {"tables": ["orders"]},
        "source_credentials": {"connection_string": "postgresql://u:p@host/db"},
        "dataset_name": "raw",
        "schedule": None,
        "write_disposition": "append",
        "enabled": True,
    }
    defaults.update(overrides)
    return PipelineConfig(**defaults)


def mock_recorder() -> MagicMock:
    """A workspace recorder whose every run is new: no finished row to send
    again (main._finished_here)."""
    recorder = MagicMock()
    recorder.finished_pipeline_run.return_value = workspace_db.RunLookup.NOT_FINISHED
    recorder.finished_transformation_run.return_value = (
        workspace_db.RunLookup.NOT_FINISHED
    )
    recorder.finished_workflow_run.return_value = workspace_db.RunLookup.NOT_FINISHED
    recorder.workflow_cancels.return_value = workspace_db.NO_CANCELS
    recorder.claim_orphaned_runs.return_value = ([], [])
    recorder.orphaned_workflow_runs.return_value = []
    return recorder


# --- _should_run tests ---


def test_should_run_first_time() -> None:
    cfg = _make_config(enabled=True, schedule="*/5 * * * *", last_run_at=None)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is True


def test_should_run_before_cron_tick() -> None:
    # Use a fixed time at minute :01 so last_run at :00 has next tick at :05.
    now = datetime(2025, 6, 1, 12, 1, 0, tzinfo=UTC)
    cfg = _make_config(
        enabled=True,
        schedule="*/5 * * * *",
        last_run_at=datetime(2025, 6, 1, 12, 0, 0, tzinfo=UTC),
    )
    assert _should_run(cfg, now) is False


def test_should_run_at_cron_tick() -> None:
    now = datetime.now(UTC)
    cfg = _make_config(
        enabled=True,
        schedule="*/5 * * * *",
        last_run_at=now - timedelta(minutes=6),
    )
    assert _should_run(cfg, now) is True


def test_should_run_disabled() -> None:
    cfg = _make_config(enabled=False, schedule="*/5 * * * *", last_run_at=None)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is False


def test_should_run_no_schedule() -> None:
    cfg = _make_config(schedule=None, enabled=True)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is False


def test_should_run_empty_schedule() -> None:
    cfg = _make_config(schedule="", enabled=True)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is False


def test_should_run_trigger_now() -> None:
    cfg = _make_config(trigger_now=True, enabled=True, schedule=None)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is True


def test_should_run_invalid_cron_returns_false() -> None:
    """B2: an invalid cron string disables this one config instead of
    raising into the tick loop and abandoning every other pipeline."""
    cfg = _make_config(
        schedule="not a cron",
        last_run_at=datetime(2025, 6, 1, tzinfo=UTC),
    )
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is False


def test_should_run_invalid_cron_never_run_before() -> None:
    """Even a never-run config must not fire on an invalid schedule."""
    cfg = _make_config(schedule="* * *", last_run_at=None)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is False


def test_should_run_backs_off_after_failure() -> None:
    """B3: a failing scheduled config waits for the next cron slot after
    the last failed attempt instead of re-firing every tick.

    Fixed timestamps — with a wall-clock `now`, a */5 boundary can land
    between `now - 1min` and `now` and flip the first assertion.
    """
    now = datetime(2025, 6, 1, 12, 2, 30, tzinfo=UTC)
    cfg = _make_config(schedule="*/5 * * * *", last_run_at=now - timedelta(minutes=30))
    main._last_failure_at.clear()
    try:
        # Failure at 12:01:30 → next slot 12:05 → not due at 12:02:30.
        main._last_failure_at["pipeline/dlt/test-pipeline"] = now - timedelta(minutes=1)
        assert _should_run(cfg, now) is False

        # Failure at 11:56:30 → next slot 12:00 → due again.
        main._last_failure_at["pipeline/dlt/test-pipeline"] = now - timedelta(minutes=6)
        assert _should_run(cfg, now) is True
    finally:
        main._last_failure_at.clear()


def test_should_run_trigger_now_bypasses_failure_backoff() -> None:
    """An explicit Run-now must fire even during failure backoff."""
    now = datetime.now(UTC)
    cfg = _make_config(trigger_now=True, schedule="*/5 * * * *")
    main._last_failure_at["pipeline/dlt/test-pipeline"] = now
    try:
        assert _should_run(cfg, now) is True
    finally:
        main._last_failure_at.clear()


def test_should_run_trigger_now_disabled() -> None:
    """A Run-now fires on a disabled pipeline: disabling stops the schedule,
    not a run a person just asked for. GetEnabledPipelines already serves a
    disabled pipeline that has a pending run, so blocking it here left that
    run pending forever."""
    cfg = _make_config(trigger_now=True, enabled=False)
    now = datetime.now(UTC)
    assert _should_run(cfg, now) is True


# --- _run_with_retry tests ---


def _success_report(cfg: PipelineConfig | PipelineTrigger) -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id=cfg.id,
        status="success",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:01:00+00:00",
        rows_loaded=42,
    )


def _failure_report(cfg: PipelineConfig) -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id=cfg.id,
        status="failed",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:01:00+00:00",
        error_message="connection reset",
    )


class TestRunWithRetry:
    """Tests for _run_with_retry."""

    def setup_method(self) -> None:
        config.PIPELINE_MAX_RETRIES = 2
        config.PIPELINE_RETRY_BASE_DELAY = 30
        main._shutdown = False
        main._recorder = None

    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_success_first_attempt(self, mock_run: MagicMock) -> None:
        """No retry when first attempt succeeds."""
        cfg = _make_config()
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "local-1", client)

        mock_run.assert_called_once()
        client.report_pipeline_run.assert_called_once()
        assert client.report_pipeline_run.call_args[0][0].status == "success"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_fail_then_succeed(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Retry after failure, only success is reported."""
        cfg = _make_config()
        mock_run.side_effect = [_failure_report(cfg), _success_report(cfg)]
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "local-1", client)

        assert mock_run.call_count == 2
        # Only the success report is sent
        client.report_pipeline_run.assert_called_once()
        assert client.report_pipeline_run.call_args[0][0].status == "success"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_all_attempts_fail(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Final failure is reported after all retries exhausted."""
        cfg = _make_config()
        mock_run.return_value = _failure_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "local-1", client)

        # 1 initial + 2 retries = 3 attempts
        assert mock_run.call_count == 3
        client.report_pipeline_run.assert_called_once()
        assert client.report_pipeline_run.call_args[0][0].status == "failed"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_shutdown_during_retry_wait(
        self,
        mock_run: MagicMock,
        mock_sleep: MagicMock,
    ) -> None:
        """Shutdown during backoff reports last failure immediately."""
        cfg = _make_config()
        mock_run.return_value = _failure_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        # Simulate shutdown after a few sleep(1) calls
        call_count = 0

        def trigger_shutdown(seconds: float) -> None:
            nonlocal call_count
            call_count += 1
            if call_count >= 3:
                main._shutdown = True

        mock_sleep.side_effect = trigger_shutdown

        main._run_with_retry(cfg, "local-1", client)

        # Only 1 attempt — shutdown happens during backoff wait
        assert mock_run.call_count == 1
        client.report_pipeline_run.assert_called_once()
        assert client.report_pipeline_run.call_args[0][0].status == "failed"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_exponential_backoff_delays(
        self,
        mock_run: MagicMock,
        mock_sleep: MagicMock,
    ) -> None:
        """Backoff delays follow base_delay * 2^attempt pattern."""
        cfg = _make_config()
        config.PIPELINE_RETRY_BASE_DELAY = 10
        mock_run.return_value = _failure_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "local-1", client)

        # 3 attempts, 2 backoff waits: 10*2^0=10s, 10*2^1=20s → 30 sleep(1) calls
        assert mock_sleep.call_count == 30

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_run_id_propagated(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """run_id is set on the report before sending."""
        cfg = _make_config()
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "run-123", client)

        report = client.report_pipeline_run.call_args[0][0]
        assert report.run_id == "run-123"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_scheduled_run_reports_its_local_id(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A run with no central trigger still reports the id it was
        recorded under.

        Without this the API mints its own id and the run exists twice
        wherever the local store and the API's store are one database.
        """
        cfg = _make_config()
        report = _success_report(cfg)
        report.run_id = ""
        mock_run.return_value = report
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._run_with_retry(cfg, "local-only-1", client)

        sent = client.report_pipeline_run.call_args[0][0]
        assert sent.run_id == "local-only-1"


# --- config/credential re-read between retries ---


class TestRefreshBetweenRetries:
    """A retry re-reads the checkout and the poll first.

    The run-start snapshot can be a poll interval plus a backoff stale by
    the time attempt 2 fires, and the checkout syncs on its own ~1-minute
    cadence — so a fix saved moments before the run lands *during* the
    retries. Without the re-read, every attempt repeats the same failure.
    """

    @pytest.fixture(autouse=True)
    def _files_mode(self, tmp_path: Path) -> Any:
        self.checkout = tmp_path / "checkout"
        (self.checkout / "pipelines").mkdir(parents=True)
        config.PIPELINES_DIR = str(self.checkout)
        config.AGE_KEY_FILE = ""
        config.PIPELINE_MAX_RETRIES = 2
        config.PIPELINE_RETRY_BASE_DELAY = 30
        main._shutdown = False
        main._recorder = None
        main._creds_cache.clear()
        main._uid_cache.clear()
        yield
        config.PIPELINES_DIR = ""
        config.AGE_KEY_FILE = ""
        main._creds_cache.clear()
        main._uid_cache.clear()

    def _client(self, polled: list[PipelineTrigger] | None) -> MagicMock:
        client = MagicMock()
        client.try_get_pipeline_triggers.return_value = polled
        client.report_pipeline_run.return_value = True
        return client

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_newer_definition_is_picked_up(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """The fix that lands mid-run reaches the next attempt."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, dataset_name="typo")
        cfg = _make_config(id=P1, name="orders", dataset_name="typo")
        seen: list[str] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(c.dataset_name)
            if len(seen) == 1:
                # The sync window lands the corrected definition.
                _write_pipeline_yaml(
                    self.checkout, "orders.yaml", P1, dataset_name="raw"
                )
                return _failure_report(c)
            return _success_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", self._client([]))

        assert seen == ["typo", "raw"]
        assert cfg.dataset_name == "raw"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    @pytest.mark.parametrize(
        ("new_id", "file_id"),
        [(P2, P2), (P2, None)],
        ids=["new-id-in-file", "file-without-id"],
    )
    def test_a_pipeline_created_again_under_its_name_is_not_taken_up(
        self,
        mock_run: MagicMock,
        mock_sleep: MagicMock,
        new_id: str,
        file_id: str | None,
    ) -> None:
        """Deleted and created again under its name while the run waited for
        its retry: the file under the name is the new pipeline's (a new uid,
        or no id: at all, and a new dlt_name). The retry keeps the run-start
        snapshot, and the report still names the pipeline that ran."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", P1, dataset_name="raw", dlt_name="pipeline_1"
        )
        cfg = _make_config(
            id=P1, name="orders", dataset_name="raw", dlt_name="pipeline_1"
        )
        seen: list[tuple[str, str]] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append((c.dataset_name, c.dlt_name))
            if len(seen) == 1:
                _write_pipeline_yaml(
                    self.checkout,
                    "orders.yaml",
                    file_id,
                    dataset_name="other",
                    dlt_name="pipeline_2",
                )
                return _failure_report(c)
            return _success_report(c)

        mock_run.side_effect = attempt
        client = self._client([_make_trigger(id=new_id, name="orders")])

        main._run_with_retry(cfg, "local-1", client)

        assert seen == [("raw", "pipeline_1"), ("raw", "pipeline_1")]
        final = client.report_pipeline_run.call_args[0][0]
        assert (final.pipeline_id, final.dlt_name) == (P1, "pipeline_1")

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_that_gains_its_dlt_name_line_is_still_taken_up(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """workspace-api writing the dlt_name the pipeline already ran under
        (its display name) is the same pipeline: the fix in the same window
        reaches the retry."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, dataset_name="typo")
        cfg = _make_config(
            id=P1, name="orders", display_name="Orders", dataset_name="typo"
        )
        seen: list[str] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(c.dataset_name)
            if len(seen) == 1:
                _write_pipeline_yaml(
                    self.checkout,
                    "orders.yaml",
                    P1,
                    display_name="Orders",
                    dataset_name="raw",
                    dlt_name="Orders",
                )
                return _failure_report(c)
            return _success_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", self._client([]))

        assert seen == ["typo", "raw"]

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_credentials_are_repolled(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A reconnected credential self-heals the run that raced it."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        cfg = _make_config(
            id=P1, name="orders", source_credentials={"token": "expired"}
        )
        client = self._client([_make_trigger(id=P1)])
        client.try_get_pipeline_triggers.return_value = [
            _make_trigger(id=P1, source_credentials={"token": "fresh"})
        ]
        seen: list[dict[str, Any]] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(dict(c.source_credentials))
            return _failure_report(c) if len(seen) == 1 else _success_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", client)

        assert seen == [{"token": "expired"}, {"token": "fresh"}]
        # The re-poll also warms the outage cache, same as a tick's poll.
        assert main._creds_cache["orders"] == {"token": "fresh"}

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_unreachable_api_keeps_run_start_credentials(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A poll that does not answer is not evidence anything changed —
        blanking the credentials would guarantee the retry fails."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        cfg = _make_config(id=P1, name="orders", source_credentials={"token": "t"})
        seen: list[dict[str, Any]] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(dict(c.source_credentials))
            return _failure_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", self._client(None))

        assert seen == [{"token": "t"}] * 3

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_pipeline_absent_from_poll_keeps_credentials(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Deleted centrally mid-run: finish the run that started rather
        than attempt it with empty credentials."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        cfg = _make_config(id=P1, name="orders", source_credentials={"token": "t"})
        seen: list[dict[str, Any]] = []

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(dict(c.source_credentials))
            return _failure_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", self._client([_make_trigger(id="other")]))

        assert seen == [{"token": "t"}] * 3

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_file_credentials_are_not_overruled_by_the_poll(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """Git truth wins outright on a retry too: the poll is asked only for
        the destination the credentials are checked against."""
        cfg = _make_config(id=P1, name="orders", source_credentials={"token": "file"})
        client = self._client(
            [_make_trigger(id=P1, source_credentials={"token": "poll"})]
        )
        mock_run.side_effect = lambda c, **_: _failure_report(c)

        from_file = _make_config(
            id=P1,
            name="orders",
            source_credentials={"token": "file"},
            has_file_credentials=True,
        )
        with patch("dlt_worker.main._reload_definition", return_value=from_file):
            main._run_with_retry(cfg, "local-1", client)

        assert cfg.source_credentials == {"token": "file"}

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_vanished_definition_keeps_the_snapshot(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """No file (deleted, or a broken checkout) degrades to the old
        behaviour — the run still finishes and is still reported."""
        cfg = _make_config(id=P1, name="orders", dataset_name="raw")
        mock_run.side_effect = lambda c, **_: _failure_report(c)
        client = self._client([])

        main._run_with_retry(cfg, "local-1", client)

        assert mock_run.call_count == 3
        assert cfg.dataset_name == "raw"
        client.report_pipeline_run.assert_called_once()
        assert client.report_pipeline_run.call_args[0][0].status == "failed"

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_broken_reload_never_fails_the_run(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """An exception in the re-read must not escape into the retry loop
        — that would abandon the run unreported."""
        cfg = _make_config(id=P1, name="orders")
        mock_run.side_effect = lambda c, **_: _failure_report(c)
        client = self._client([])

        with patch("dlt_worker.main._reload_definition", side_effect=OSError("boom")):
            main._run_with_retry(cfg, "local-1", client)

        assert mock_run.call_count == 3
        client.report_pipeline_run.assert_called_once()

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_run_identity_survives_the_refresh(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """The checkout carries no trigger or watermark, so the re-read
        must not reset the ones the tick admitted the run with — that
        would re-arm a Run-now that already fired."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, dataset_name="typo")
        last_run = datetime(2026, 8, 22, 4, 0, tzinfo=UTC)
        cfg = _make_config(
            id=P1,
            name="orders",
            dataset_name="typo",
            trigger_now=True,
            pending_run_id="run-9",
            last_run_at=last_run,
        )

        def attempt(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(self.checkout, "orders.yaml", P1, dataset_name="raw")
            return _failure_report(c)

        mock_run.side_effect = attempt

        main._run_with_retry(cfg, "local-1", self._client([]))

        assert cfg.dataset_name == "raw"
        assert cfg.trigger_now is True
        assert cfg.pending_run_id == "run-9"
        assert cfg.last_run_at == last_run

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_no_re_read_when_the_first_attempt_succeeds(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """The common path pays nothing: no reload, no extra poll."""
        cfg = _make_config(id=P1, name="orders")
        mock_run.side_effect = lambda c, **_: _success_report(c)
        client = self._client([])

        with patch("dlt_worker.main._reload_definition") as mock_reload:
            main._run_with_retry(cfg, "local-1", client)

        mock_reload.assert_not_called()
        client.try_get_pipeline_triggers.assert_not_called()


# --- files mode (_run_due_pipelines) ---


def _make_trigger(**overrides: Any) -> PipelineTrigger:
    """One record of the poll's trigger feed. Note what it cannot express:
    a schedule, a source config, an `enabled` flag. Since the Phase 2.5
    shrink those are not on the wire at all, so "the poll cannot overrule
    the file" is a property of the type rather than of the worker."""
    defaults: dict[str, Any] = {"id": P1}
    defaults.update(overrides)
    return PipelineTrigger(**defaults)


def _write_pipeline_yaml(
    pipelines_dir: Path, filename: str, pipeline_id: str | None, **overrides: Any
) -> None:
    fields: dict[str, Any] = {
        "id": pipeline_id,
        "name": filename.removesuffix(".yaml"),
        "source_type": "sql_database",
        "source_config": {"tables": ["orders"]},
        "dataset_name": "raw",
        "schedule": "*/5 * * * *",
        "enabled": True,
    }
    fields.update(overrides)
    lines = []
    for key, value in fields.items():
        if value is None:
            continue  # rendered files omit empty fields (yaml omitempty)
        if isinstance(value, dict):
            lines.append(f"{key}:")
            for k, v in value.items():
                lines.append(f"  {k}: {v}")
        elif isinstance(value, bool):
            lines.append(f"{key}: {str(value).lower()}")
        else:
            lines.append(f"{key}: {value!r}")
    (pipelines_dir / "pipelines" / filename).write_text("\n".join(lines) + "\n")


class TestRunDuePipelinesFiles:
    """Files mode: definitions/schedules from the checkout, triggers and
    credentials from the poll, last_run_at worker-owned."""

    @pytest.fixture(autouse=True)
    def _files_mode(self, tmp_path: Path) -> Any:
        self.checkout = tmp_path / "checkout"
        (self.checkout / "pipelines").mkdir(parents=True)
        self.state_dir = tmp_path / "state"
        self.state_dir.mkdir()
        config.PIPELINES_DIR = str(self.checkout)
        config.DLT_STATE_DIR = str(self.state_dir)
        config.AGE_KEY_FILE = ""
        main._shutdown = False
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._served_dlt_cache.clear()
        main._mismatch_reported.clear()
        main._moved_reported.clear()
        main._last_failure_at.clear()
        yield
        config.PIPELINES_DIR = ""
        config.AGE_KEY_FILE = ""
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()

    def _client(self, polled: list[PipelineTrigger] | None) -> MagicMock:
        client = MagicMock()
        client.try_get_pipeline_triggers.return_value = polled
        client.report_pipeline_run.return_value = True
        return client

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_dispatcher_uses_files_mode(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """Definitions come from the checkout and the poll is consulted
        once, for triggers. There is no longer a full-truth accessor to
        avoid — the poll cannot serve a definition at all."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        client = self._client([])

        main._run_due_pipelines(client)

        client.try_get_pipeline_triggers.assert_called_once()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_central_down_scheduled_run_fires_with_cached_creds(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """The Phase 2 acceptance property: a due run fires during a
        central outage using in-memory-cached credentials."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        cfg = _make_config(id=P1)
        mock_run.return_value = _success_report(cfg)

        # First tick: central up, credentials get cached, run fires.
        api_cfg = _make_trigger(id=P1, source_credentials={"key": "s3cr3t"})
        client = self._client([api_cfg])
        succeeded = main._run_due_pipelines(client)
        assert succeeded == {P1}

        # Second tick: central down, schedule due again after 6 minutes.
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/orders", datetime.now(UTC) - timedelta(minutes=6), P1)
        down = self._client(None)
        succeeded = main._run_due_pipelines(down)

        assert succeeded == {P1}
        ran_cfg = mock_run.call_args[0][0]
        assert ran_cfg.source_credentials == {"key": "s3cr3t"}

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_outage_start_rekeys_scheduler_state_and_fires_nothing_early(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A worker from before names wrote scheduler.json under pipeline ids.
        Started while the API is down, it re-keys from the files' id: before
        it prunes, so nothing reads as never-run and fires at once."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule="0 0 * * *")
        _write_pipeline_yaml(
            self.checkout,
            "sales.yaml",
            P2,
            schedule="0 0 * * *",
            dlt_name="pipeline_2",
        )
        ran_today = datetime.now(UTC) - timedelta(minutes=1)
        (self.state_dir / "scheduler.json").write_text(
            json.dumps({P1: ran_today.isoformat(), P2: ran_today.isoformat()})
        )
        self._age_key({"orders": {"password": "x"}, "sales": {"password": "y"}})

        succeeded = main._run_due_pipelines(self._client(None))

        assert succeeded == set()
        mock_run.assert_not_called()
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/orders") == ran_today
        assert state.get("dlt/pipeline_2") == ran_today
        # Kept for a worker rolled back to the id-keyed version.
        assert state.get(P1) == ran_today and state.get(P2) == ran_today

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_without_id_runs_under_the_uid_the_poll_names(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """No id: in the file: the poll's record for its name gives the uid,
        and the report carries it with the file's dlt_name, never the slug."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule=None, dlt_name="pipeline_1"
        )
        mock_run.side_effect = lambda c, **_: _success_report(c)
        client = self._client(
            [_make_trigger(id=P1, name="orders", trigger_now=True, pending_run_id="r1")]
        )

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        assert mock_run.call_args[0][0].id == P1
        final = client.report_pipeline_run.call_args[0][0]
        assert (final.pipeline_id, final.dlt_name) == (P1, "pipeline_1")
        running = client.report_pipeline_run.call_args_list[0][0][0]
        assert (running.status, running.dlt_name) == ("running", "pipeline_1")

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_without_id_no_poll_has_named_is_not_run(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """Not imported yet: nothing could record or report the run."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", None)
        self._age_key({"orders": {"password": "x"}})

        assert main._run_due_pipelines(self._client(None)) == set()
        assert main._run_due_pipelines(self._client([])) == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_moved_file_runs_only_once_the_poll_serves_its_name(
        self,
        mock_run: MagicMock,
        mock_snapshot: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """git mv orders.yaml sales.yaml, the file still carrying id:: until
        workspace-api takes the move (it refuses every id: line, so it keeps
        the pipeline as orders), the moved file is not run under its new
        stem — not by the poll's run-now, not from the cache while the API
        is down. Once the poll serves sales, it runs."""
        _write_pipeline_yaml(
            self.checkout, "sales.yaml", P1, schedule=None, dlt_name="pipeline_1"
        )
        mock_run.side_effect = lambda c, **_: _success_report(c)
        ran = datetime.now(UTC) - timedelta(hours=1)
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/pipeline_1", ran, P1)

        def poll(name: str) -> list[PipelineTrigger]:
            return [
                _make_trigger(
                    id=P1,
                    name=name,
                    trigger_now=True,
                    pending_run_id="r1",
                    source_credentials={"key": "k"},
                )
            ]

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            for _ in range(2):
                assert main._run_due_pipelines(self._client(poll("orders"))) == set()
            assert main._uid_cache.get("orders") == P1
            assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()
        assert sum("a move it has not taken" in r.message for r in caplog.records) == 1
        # Its last run is kept meanwhile, under its dlt name and its id.
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/pipeline_1") == ran and state.get(P1) == ran

        assert main._run_due_pipelines(self._client(poll("sales"))) == {P1}
        assert mock_run.call_args[0][0].name == "sales"
        assert mock_run.call_args[0][0].source_credentials == {"key": "k"}

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_moved_file_without_id_is_not_run_under_its_new_stem(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """The same move with the file as workspace-api renders it (no id:):
        the poll serves the pipeline as orders, so sales has no uid."""
        _write_pipeline_yaml(
            self.checkout,
            "sales.yaml",
            None,
            schedule="* * * * *",
            dlt_name="pipeline_1",
        )
        self._age_key({"sales": {"password": "x"}})
        poll = _make_trigger(
            id=P1,
            name="orders",
            dlt_name="pipeline_1",
            trigger_now=True,
            pending_run_id="r1",
        )
        assert main._run_due_pipelines(self._client([poll])) == set()
        main._uid_cache["orders"] = P1
        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_recreated_pipeline_gets_no_cached_credentials_of_the_old(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """orders re-created (a new id) while the API is down: the cache
        holds the old orders' credentials, which are not this pipeline's."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        mock_run.side_effect = lambda c, **_: _success_report(c)
        main._run_due_pipelines(
            self._client([_make_trigger(id=P1, source_credentials={"key": "old"})])
        )
        (self.checkout / "pipelines" / "orders.yaml").unlink()
        _write_pipeline_yaml(self.checkout, "orders.yaml", P2)
        mock_run.reset_mock()

        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_copied_file_does_not_run_twice(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """Two files with one id: one pipeline, run once."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        _write_pipeline_yaml(self.checkout, "orders-copy.yaml", P1, schedule=None)
        mock_run.side_effect = lambda c, **_: _success_report(c)
        client = self._client(
            [_make_trigger(id=P1, name="orders", trigger_now=True, pending_run_id="r1")]
        )

        assert main._run_due_pipelines(client) == {P1}
        assert mock_run.call_count == 1
        assert mock_run.call_args[0][0].name == "orders"

        # No served name (an older API): the original, not the copy that
        # sorts before it.
        main._last_failure_at.clear()
        mock_run.reset_mock()
        old_api = self._client(
            [_make_trigger(id=P1, trigger_now=True, pending_run_id="r2")]
        )
        assert main._run_due_pipelines(old_api) == {P1}
        assert mock_run.call_count == 1
        assert mock_run.call_args[0][0].name == "orders"

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_moved_file_keeps_its_schedule_during_an_outage(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """The converge moved a file (or an older API renamed one): same id,
        new stem. Its last run follows it, with no API to re-seed from."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule="0 0 * * *")
        ran_today = datetime.now(UTC) - timedelta(minutes=1)
        SchedulerState.load(str(self.state_dir)).record("Orders_EU", ran_today, P1)
        self._age_key({"orders": {"password": "x"}})

        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/orders") == ran_today
        assert "Orders_EU" not in state

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_delete_and_recreate_under_the_same_name_starts_fresh(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """orders deleted, then a new orders created: the new one is a new
        pipeline. Its schedule reads never-run (the old entry was pruned with
        the file) and it runs under its own dlt_name, so no load state of the
        old one is restored into it."""
        from dlt_worker.pipeline_runner import dlt_pipeline_name

        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, dlt_name="pipeline_old")
        mock_run.side_effect = lambda c, **_: _success_report(c)
        client = self._client([_make_trigger(id=P1)])
        assert main._run_due_pipelines(client) == {P1}
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/pipeline_old") is not None

        (self.checkout / "pipelines" / "orders.yaml").unlink()
        assert main._run_due_pipelines(self._client([])) == set()
        assert SchedulerState.load(str(self.state_dir)).get("dlt/pipeline_old") is None

        _write_pipeline_yaml(self.checkout, "orders.yaml", P2, dlt_name="pipeline_new")
        client = self._client([_make_trigger(id=P2, name="orders")])
        assert main._run_due_pipelines(client) == {P2}
        ran = mock_run.call_args[0][0]
        assert ran.id == P2
        assert dlt_pipeline_name(ran) == "pipeline_new"

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_lagging_file_of_a_recreated_pipeline_is_not_run(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """orders deleted and created again while the checkout still holds
        the old file (no id:). The poll's record for the name is the new
        pipeline's, and its dlt_name is not the file's: the file is not run
        under the new uid, and the new pipeline's run now waits for its own
        file. Also during an outage, from what the last poll served."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule=None, dlt_name="pipeline_old"
        )
        self._age_key({"orders": {"password": "x"}})
        mock_run.side_effect = lambda c, **_: _success_report(c)
        new = _make_trigger(
            id=P2,
            name="orders",
            dlt_name="pipeline_new",
            trigger_now=True,
            pending_run_id="r1",
        )

        assert main._run_due_pipelines(self._client([new])) == set()
        mock_run.assert_not_called()
        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()

        # The converge writes the new pipeline's file: it runs.
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule=None, dlt_name="pipeline_new"
        )
        assert main._run_due_pipelines(self._client([new])) == {P2}
        ran = mock_run.call_args[0][0]
        assert (ran.id, ran.dlt_name) == (P2, "pipeline_new")

    @pytest.mark.parametrize(
        ("display", "served_dlt", "runs"),
        [
            ("orders", "", True),  # workspace-api before 0.58.0: no check
            ("orders", "orders", True),  # the display name dlt accepts
            # A valid display name runs under itself, never the uid's name:
            # this is the old pipeline's file, the uid a re-created one's.
            ("orders", "pipeline_" + P1.replace("-", ""), False),
            ("orders", "pipeline_other", False),
            # One dlt refuses runs under the uid's name.
            ("merge-0.27-check", "pipeline_" + P1.replace("-", ""), True),
            ("merge-0.27-check", "merge-0.27-check", False),
        ],
    )
    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_without_dlt_name_is_checked_against_what_it_would_run_under(
        self,
        mock_run: MagicMock,
        mock_snapshot: MagicMock,
        display: str,
        served_dlt: str,
        runs: bool,
    ) -> None:
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule=None, name=display
        )
        mock_run.side_effect = lambda c, **_: _success_report(c)
        client = self._client(
            [
                _make_trigger(
                    id=P1,
                    name="orders",
                    dlt_name=served_dlt,
                    trigger_now=True,
                    pending_run_id="r1",
                )
            ]
        )

        assert main._run_due_pipelines(client) == ({P1} if runs else set())
        assert mock_run.called == runs

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_late_finish_does_not_stamp_a_pipeline_recreated_under_its_name(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """orders runs; while it runs it is deleted and created again (the
        converge has written the new file). Its finish stamps the old
        pipeline's entry, so the new orders reads as never run and fires on
        its first tick instead of waiting for its next slot."""
        _write_pipeline_yaml(
            self.checkout,
            "orders.yaml",
            None,
            schedule="0 0 * * *",
            dlt_name="pipeline_old",
        )
        old = _make_trigger(id=P1, name="orders", dlt_name="pipeline_old")
        new = _make_trigger(id=P2, name="orders", dlt_name="pipeline_new")

        def run_and_recreate(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(
                self.checkout,
                "orders.yaml",
                None,
                schedule="0 0 * * *",
                dlt_name="pipeline_new",
            )
            return _success_report(c)

        mock_run.side_effect = run_and_recreate
        assert main._run_due_pipelines(self._client([old])) == {P1}
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/pipeline_old") is not None
        assert state.get("dlt/pipeline_new") is None and "orders" not in state

        mock_run.side_effect = lambda c, **_: _success_report(c)
        assert main._run_due_pipelines(self._client([new])) == {P2}
        assert mock_run.call_args[0][0].dlt_name == "pipeline_new"
        state = SchedulerState.load(str(self.state_dir))
        assert "dlt/pipeline_old" not in state

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_late_failure_does_not_back_off_a_pipeline_recreated_under_its_name(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """orders fails; while it ran it was deleted and created again. The
        failure backs off the old dlt_name, so the new orders runs on its
        first tick."""
        _write_pipeline_yaml(
            self.checkout,
            "orders.yaml",
            None,
            schedule="0 0 * * *",
            dlt_name="pipeline_old",
        )
        old = _make_trigger(id=P1, name="orders", dlt_name="pipeline_old")
        new = _make_trigger(id=P2, name="orders", dlt_name="pipeline_new")

        def fail_and_recreate(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(
                self.checkout,
                "orders.yaml",
                None,
                schedule="0 0 * * *",
                dlt_name="pipeline_new",
            )
            return _failure_report(c)

        mock_run.side_effect = fail_and_recreate
        with patch("dlt_worker.main.time.sleep"):
            assert main._run_due_pipelines(self._client([old])) == set()
        assert "pipeline/dlt/pipeline_old" in main._last_failure_at

        mock_run.reset_mock()
        mock_run.side_effect = lambda c, **_: _success_report(c)
        assert main._run_due_pipelines(self._client([new])) == {P2}
        assert mock_run.call_args[0][0].dlt_name == "pipeline_new"

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_upgrade_during_an_outage_keeps_name_keyed_state(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A worker that kept scheduler.json by name (0.32.0 to 0.33.0),
        files without id:, the API down: the name's entry becomes the
        dlt_name's, and nothing reads as never run."""
        _write_pipeline_yaml(
            self.checkout,
            "orders.yaml",
            None,
            schedule="0 0 * * *",
            dlt_name="pipeline_1",
        )
        ran_today = datetime.now(UTC) - timedelta(minutes=1)
        (self.state_dir / "scheduler.json").write_text(
            json.dumps({"orders": ran_today.isoformat()})
        )
        self._age_key({"orders": {"password": "x"}})
        main._uid_cache["orders"] = P1

        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/pipeline_1") == ran_today
        assert "orders" not in state

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_stamped_with_its_dlt_name_keeps_its_last_run(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A hand-written file runs under its display name; workspace-api's
        converge then writes that name as its dlt_name. Same key, so with the
        API down nothing reads as never run."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", None, schedule="0 0 * * *")
        ran_today = datetime.now(UTC) - timedelta(minutes=1)
        state = SchedulerState.load(str(self.state_dir))
        state.record(
            main._state_key(_make_config(name="orders", dlt_name="")), ran_today
        )
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule="0 0 * * *", dlt_name="orders"
        )
        self._age_key({"orders": {"password": "x"}})
        main._uid_cache["orders"] = P1

        assert main._run_due_pipelines(self._client(None)) == set()
        mock_run.assert_not_called()
        assert SchedulerState.load(str(self.state_dir)).get("dlt/orders") == ran_today

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_file_without_id_is_not_joined_to_a_uid_the_poll_no_longer_serves(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """The pipeline was deleted: the poll answers without it. The uid it
        served last is not taken, though the file's dlt name would match."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", None, schedule="0 0 * * *")
        self._age_key({"orders": {"password": "x"}})
        main._uid_cache["orders"] = P1
        main._served_dlt_cache["orders"] = "orders"

        assert main._run_due_pipelines(self._client([])) == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_a_mismatch_is_logged_once_and_not_offered_to_workflows(
        self,
        mock_run: MagicMock,
        mock_snapshot: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", None, schedule=None)
        poll = _make_trigger(
            id=P2, name="orders", dlt_name="pipeline_new", trigger_now=True
        )
        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            for _ in range(3):
                assert main._run_due_pipelines(self._client([poll])) == set()
        mock_run.assert_not_called()
        assert (
            sum("not the one workspace-api keeps" in r.message for r in caplog.records)
            == 1
        )

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_central_down_no_cached_creds_skips_gracefully(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        client = self._client(None)

        succeeded = main._run_due_pipelines(client)

        assert succeeded == set()
        mock_run.assert_not_called()
        # Not recorded — the run retries as soon as credentials appear.
        assert SchedulerState.load(str(self.state_dir)).get("dlt/orders") is None

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_trigger_now_joined_by_id(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        cfg = _make_config(id=P1)
        mock_run.return_value = _success_report(cfg)
        api_cfg = _make_trigger(id=P1, trigger_now=True, pending_run_id="run-9")
        client = self._client([api_cfg])

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        # The pending run id flows into the "running" report.
        running = client.report_pipeline_run.call_args_list[0][0][0]
        assert running.status == "running"
        assert running.run_id == "run-9"

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_polled_definitions_ignored(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """File truth wins: a file-disabled pipeline stays put while the
        poll answers normally. Since the Phase 2.5 shrink the poll has no
        `enabled` to overrule it with — _make_trigger cannot express one —
        so this guards the worker's half: nothing in the trigger feed
        re-enables a pipeline the file disabled.

        Deliberately not asserted here: a *trigger*, which does fire on a
        file-disabled pipeline (test_trigger_runs_a_file_disabled_pipeline)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, enabled=False)
        api_cfg = _make_trigger(id=P1)
        client = self._client([api_cfg])

        succeeded = main._run_due_pipelines(client)

        assert succeeded == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_trigger_runs_a_file_disabled_pipeline(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A Run-now on a disabled pipeline fires in files mode too. The
        server hands out the pending run (`enabled = true OR pr.id IS NOT
        NULL`); refusing it here is what left the run pending forever."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, enabled=False)
        api_cfg = _make_trigger(id=P1, trigger_now=True)
        client = self._client([api_cfg])
        mock_run.return_value = _success_report(api_cfg)

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        mock_run.assert_called_once()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_migration_seeds_api_last_run_at_once(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A pipeline unknown to scheduler.json adopts central's
        last_run_at instead of re-firing as "never ran"."""
        # The next cron fire must stay in the future for the duration of the
        # test no matter when it runs: the fixed */5 schedule used before
        # made this fail whenever the suite ran in the minute right after a
        # 5-minute boundary (the pipeline really was due then). An hourly
        # schedule anchored ~30 minutes away from "now" cannot come due.
        now = datetime.now(UTC)
        schedule = f"{(now.minute + 30) % 60} * * * *"
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=schedule)
        recent = now - timedelta(minutes=1)
        api_cfg = _make_trigger(id=P1, last_run_at=recent)
        client = self._client([api_cfg])

        succeeded = main._run_due_pipelines(client)

        # Ran 1 minute ago, next fire ~30 minutes out — not due, now seeded.
        assert succeeded == set()
        mock_run.assert_not_called()
        assert SchedulerState.load(str(self.state_dir)).get("dlt/orders") == recent

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_local_state_wins_over_polled_last_run_at(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """Once seeded, central's last_run_at is ignored (worker owns it)."""
        # Anchored-away hourly schedule for the same reason as in
        # test_migration_seeds_api_last_run_at_once: a fixed */5 schedule is
        # genuinely due right after every 5-minute wall-clock boundary.
        now = datetime.now(UTC)
        schedule = f"{(now.minute + 30) % 60} * * * *"
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=schedule)
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/orders", now - timedelta(minutes=1), P1)
        stale = now - timedelta(hours=2)
        client = self._client([_make_trigger(id=P1, last_run_at=stale)])

        succeeded = main._run_due_pipelines(client)

        assert succeeded == set()
        mock_run.assert_not_called()

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_success_recorded_failure_not(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        config.PIPELINE_MAX_RETRIES = 0
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        _write_pipeline_yaml(self.checkout, "sales.yaml", P2, schedule=None)
        ok = _make_config(id=P1)
        bad = _make_config(id=P2)
        mock_run.side_effect = lambda cfg, **_: (
            _success_report(ok) if cfg.id == P1 else _failure_report(bad)
        )
        client = self._client(
            [
                _make_trigger(id=P1, trigger_now=True),
                _make_trigger(id=P2, trigger_now=True),
            ]
        )

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/orders") is not None
        assert state.get("dlt/sales") is None  # failure re-fires, like legacy mode
        mock_snapshot.assert_called_once()  # only for the success

    # --- age credential files (Phase 3) ---

    def _age_key(self, creds_by_stem: dict[str, dict[str, Any]]) -> None:
        """Enable file credentials: keypair + encrypted files per stem."""
        import json

        import pyrage

        identity = pyrage.x25519.Identity.generate()
        key_file = self.checkout.parent / "key.txt"
        key_file.write_text(f"{identity}\n")
        config.AGE_KEY_FILE = str(key_file)
        for stem, creds in creds_by_stem.items():
            ciphertext = pyrage.encrypt(
                json.dumps(creds).encode(), [identity.to_public()]
            )
            (self.checkout / "pipelines" / f"{stem}.credentials.age").write_bytes(
                ciphertext
            )

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_fresh_process_central_down_runs_from_credential_file(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """The Phase 3 acceptance property: a fresh worker process (empty
        credential cache) fires a due run during a central outage using
        credentials decrypted from the checkout."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        self._age_key({"orders": {"password": "fr0m-f1le"}})
        cfg = _make_config(id=P1)
        mock_run.return_value = _success_report(cfg)
        assert main._creds_cache == {}  # fresh process, nothing cached
        client = self._client(None)  # central down

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        ran_cfg = mock_run.call_args[0][0]
        assert ran_cfg.source_credentials == {"password": "fr0m-f1le"}

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_file_credentials_win_over_polled(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """Git truth wins: polled/cached credentials are not consulted for
        a pipeline whose credential file decrypted."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        self._age_key({"orders": {"password": "fr0m-f1le"}})
        cfg = _make_config(id=P1)
        mock_run.return_value = _success_report(cfg)
        api_cfg = _make_trigger(
            id=P1, trigger_now=True, source_credentials={"password": "stale"}
        )
        client = self._client([api_cfg])

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P1}
        ran_cfg = mock_run.call_args[0][0]
        assert ran_cfg.source_credentials == {"password": "fr0m-f1le"}

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_no_credential_file_keeps_cache_fallback(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A pipeline without a credential file keeps the 0.1.0 behavior:
        cached credentials during an outage, skip when nothing is known."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        _write_pipeline_yaml(self.checkout, "sales.yaml", P2)
        self._age_key({"orders": {"password": "fr0m-f1le"}})  # p1 only
        ok1, ok2 = _make_config(id=P1), _make_config(id=P2)
        mock_run.side_effect = lambda cfg, **_: (
            _success_report(ok1) if cfg.id == P1 else _success_report(ok2)
        )
        client = self._client(None)  # central down, empty cache

        succeeded = main._run_due_pipelines(client)

        # p1 runs from its file; p2 has no file, no cache → skipped.
        assert succeeded == {P1}

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_prune_on_file_removal(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/orders", datetime.now(UTC), P1)
        state.record("dlt/gone", datetime.now(UTC), P2)
        client = self._client([])

        main._run_due_pipelines(client)

        reloaded = SchedulerState.load(str(self.state_dir))
        assert reloaded.get("dlt/orders") is not None and reloaded.get(P1) is not None
        assert reloaded.get("dlt/gone") is None and reloaded.get(P2) is None

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_prune_suppressed_on_bad_file(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """A transiently broken file must not lose its last_run_at."""
        (self.checkout / "pipelines" / "broken.yaml").write_text("id: [unclosed\n")
        state = SchedulerState.load(str(self.state_dir))
        kept = datetime.now(UTC)
        state.record("p-broken", kept)
        client = self._client([])

        main._run_due_pipelines(client)

        assert SchedulerState.load(str(self.state_dir)).get("p-broken") == kept

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_one_crashing_pipeline_does_not_stop_the_tick(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """B2b: an exception escaping one pipeline's processing is isolated
        to that pipeline — later pipelines in the same tick still run."""
        _write_pipeline_yaml(self.checkout, "a.yaml", P1, trigger_now=None)
        _write_pipeline_yaml(self.checkout, "b.yaml", P2, trigger_now=None)
        ok = _make_config(id=P2)

        def run(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            if cfg.id == P1:
                raise RuntimeError("boom")
            return _success_report(ok)

        mock_run.side_effect = run
        client = self._client([_make_trigger(id=P1), _make_trigger(id=P2)])

        succeeded = main._run_due_pipelines(client)

        assert succeeded == {P2}

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_failing_pipeline_does_not_refire_next_tick(
        self, mock_run: MagicMock, mock_snapshot: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """B3 end-to-end: after a failed run, the next tick within the same
        cron window skips the pipeline; it becomes due again a slot later.

        Daily schedule so no cron boundary can fall between the two ticks.
        """
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule="0 0 * * *")
        cfg = _make_config(id=P1)
        mock_run.return_value = _failure_report(cfg)
        client = self._client([_make_trigger(id=P1)])

        main._run_due_pipelines(client)  # never-run → fires, fails
        assert mock_run.call_count > 0
        calls_after_first_tick = mock_run.call_count

        main._run_due_pipelines(client)  # immediately after → backed off
        assert mock_run.call_count == calls_after_first_tick

        # A cron slot later the pipeline is due again.
        main._last_failure_at["pipeline/dlt/orders"] = datetime.now(UTC) - timedelta(
            hours=25
        )
        main._run_due_pipelines(client)
        assert mock_run.call_count > calls_after_first_tick

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_absent_from_successful_poll_skips_instead_of_empty_creds(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """B6: central answered but omitted the pipeline (deleted centrally,
        mirror lag on delete); with no credential file and no cache the run
        must be skipped, not fired with empty credentials."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        client = self._client([])  # successful poll, pipeline absent

        succeeded = main._run_due_pipelines(client)

        assert succeeded == set()
        mock_run.assert_not_called()
        # Not recorded — the run retries once credentials appear.
        assert SchedulerState.load(str(self.state_dir)).get("dlt/orders") is None

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_creds_cache_evicts_pipelines_deleted_everywhere(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """S6: credentials of a deleted pipeline must not linger in memory
        for the process lifetime — evicted once the id is gone from both a
        successful poll and an error-free file set. Absence from just the
        poll keeps the entry (outage resilience)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        _write_pipeline_yaml(self.checkout, "sales.yaml", P2, schedule=None)
        client = self._client(
            [
                _make_trigger(id=P1, source_credentials={"k": "1"}),
                _make_trigger(id=P2, source_credentials={"k": "2"}),
            ]
        )
        main._run_due_pipelines(client)
        assert set(main._creds_cache) == {"orders", "sales"}

        # p2 absent from the poll but its file remains: entry kept.
        client = self._client([_make_trigger(id=P1, source_credentials={"k": "1"})])
        main._run_due_pipelines(client)
        assert set(main._creds_cache) == {"orders", "sales"}

        # p2 deleted from files too: entry evicted.
        (self.checkout / "pipelines" / "sales.yaml").unlink()
        main._run_due_pipelines(client)
        assert set(main._creds_cache) == {"orders"}


# --- transformation scheduling ---


def _make_tconfig(**overrides: Any) -> TransformationConfig:
    defaults: dict[str, Any] = {
        "id": "t1",
        "name": "nightly",
        "repo_url": "",
        "repo_ref": "main",
        "git_credentials": {},
        "schedule": None,
        "trigger_after_pipeline_id": "",
        "dbt_selector": "",
        "enabled": True,
    }
    defaults.update(overrides)
    return TransformationConfig(**defaults)


def _transformation_report(status: str = "success") -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id="t1",
        status=status,
        started_at="2025-06-01T12:00:00Z",
        completed_at="2025-06-01T12:05:00Z",
    )


class TestRunDueTransformations:
    """Tests for main._run_due_transformations."""

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_chained_after_pipeline_success(self, mock_run: MagicMock) -> None:
        cfg = _make_tconfig(trigger_after_pipeline_id=P1)
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]
        client.report_transformation_run.return_value = True
        mock_run.return_value = _transformation_report()

        main._run_due_transformations(client, succeeded_pipelines={P1})

        mock_run.assert_called_once_with(cfg, cancel=None)
        client.report_transformation_run.assert_called_once()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_not_chained_after_a_run_of_another_pipeline_under_its_name(
        self, mock_run: MagicMock
    ) -> None:
        """Only the uid counts: a success of the pipeline that had the name
        before (P1) does not chain a transformation that runs after the one
        created under it since (P2)."""
        cfg = _make_tconfig(trigger_after_pipeline_id=P2)
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]

        main._run_due_transformations(client, succeeded_pipelines={P1, "orders"})

        mock_run.assert_not_called()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_not_chained_without_pipeline_success(self, mock_run: MagicMock) -> None:
        cfg = _make_tconfig(trigger_after_pipeline_id=P1)
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]

        main._run_due_transformations(client, succeeded_pipelines=set())

        mock_run.assert_not_called()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_trigger_now_and_chained_runs_once(self, mock_run: MagicMock) -> None:
        cfg = _make_tconfig(
            trigger_after_pipeline_id=P1,
            trigger_now=True,
        )
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]
        client.report_transformation_run.return_value = True
        mock_run.return_value = _transformation_report()

        main._run_due_transformations(client, succeeded_pipelines={P1})

        mock_run.assert_called_once()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_disabled_never_runs(self, mock_run: MagicMock) -> None:
        cfg = _make_tconfig(
            enabled=False,
            trigger_after_pipeline_id=P1,
            trigger_now=True,
        )
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]

        main._run_due_transformations(client, succeeded_pipelines={P1})

        mock_run.assert_not_called()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_fetch_error_is_swallowed(self, mock_run: MagicMock) -> None:
        client = MagicMock()
        client.get_transformation_configs.side_effect = RuntimeError("boom")

        # Must not raise — pipeline processing already happened.
        main._run_due_transformations(client, succeeded_pipelines=set())

        mock_run.assert_not_called()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_one_crashing_transformation_does_not_stop_the_tick(
        self, mock_run: MagicMock
    ) -> None:
        """B2b: an exception escaping one transformation's processing must
        not abandon the remaining transformations in the tick."""
        bad = _make_tconfig(id="t1", trigger_now=True)
        good = _make_tconfig(id="t2", trigger_now=True)
        client = MagicMock()
        client.get_transformation_configs.return_value = [bad, good]
        client.report_transformation_run.return_value = True

        def run(cfg: TransformationConfig, **_: Any) -> TransformationRunReport:
            if cfg.id == "t1":
                raise RuntimeError("boom")
            return _transformation_report()

        mock_run.side_effect = run

        main._run_due_transformations(client, succeeded_pipelines=set())

        assert mock_run.call_count == 2

    def test_should_run_works_for_transformations(self) -> None:
        now = datetime.now(UTC)
        cfg = _make_tconfig(
            schedule="*/5 * * * *", last_run_at=now - timedelta(minutes=6)
        )
        assert _should_run(cfg, now) is True


# --- local-first run recording (WORKSPACE_DB_URL) ---


class TestLocalFirstRecording:
    """With a recorder active, every run lands in the workspace database
    before and after execution, and central reporting degrades to
    bounded-retry best-effort — the local row is the record."""

    def setup_method(self) -> None:
        config.PIPELINE_MAX_RETRIES = 0
        main._shutdown = False
        self.recorder = mock_recorder()
        main._recorder = self.recorder

    def teardown_method(self) -> None:
        main._recorder = None

    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_pipeline_recorded_start_and_end(self, mock_run: MagicMock) -> None:
        cfg = _make_config(trigger_now=True)
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        tick = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
        begun = tick + timedelta(minutes=3)
        with patch("dlt_worker.main._utcnow", return_value=begun):
            main._execute_pipeline(cfg, tick, client)

        rec = self.recorder
        rec.record_pipeline_run_start.assert_called_once()
        run_id, pipeline_id, started_at = rec.record_pipeline_run_start.call_args[0]
        assert pipeline_id == cfg.id
        # When the run began, not when the tick that admitted it did.
        assert started_at == begun
        rec.record_pipeline_run_end.assert_called_once()
        end_run_id, end_report = rec.record_pipeline_run_end.call_args[0]
        assert end_run_id == run_id  # one identity from start to end
        assert end_report.status == "success"

    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_pending_run_id_reused_as_local_id(self, mock_run: MagicMock) -> None:
        """A central Run-now id becomes the local row id too — the same
        run has one identity in both stores."""
        cfg = _make_config(trigger_now=True, pending_run_id="run-42")
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._execute_pipeline(cfg, datetime.now(UTC), client)

        assert self.recorder.record_pipeline_run_start.call_args[0][0] == "run-42"

    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_scheduled_run_gets_generated_uuid(self, mock_run: MagicMock) -> None:
        cfg = _make_config(trigger_now=True)
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        main._execute_pipeline(cfg, datetime.now(UTC), client)

        run_id = self.recorder.record_pipeline_run_start.call_args[0][0]
        uuid.UUID(run_id)  # raises if not a valid worker-generated UUID

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_central_report_retried_best_effort(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """A central report failure is retried a bounded number of times
        and never fails the run — the local row is already written."""
        cfg = _make_config()
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = False

        report = main._run_with_retry(cfg, "local-1", client)

        assert report is not None and report.status == "success"
        assert client.report_pipeline_run.call_count == main._CENTRAL_REPORT_ATTEMPTS
        self.recorder.record_pipeline_run_end.assert_called_once()

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_central_report_single_shot_without_recorder(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        """WORKSPACE_DB_URL unset = today's behavior: one attempt."""
        main._recorder = None
        cfg = _make_config()
        mock_run.return_value = _success_report(cfg)
        client = MagicMock()
        client.report_pipeline_run.return_value = False

        main._run_with_retry(cfg, "local-1", client)

        client.report_pipeline_run.assert_called_once()

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_transformation_recorded_start_and_end(self, mock_run: MagicMock) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        client = MagicMock()
        client.get_transformation_configs.return_value = [cfg]
        client.report_transformation_run.return_value = True
        mock_run.return_value = _transformation_report()

        main._run_due_transformations(client, succeeded_pipelines=set())

        rec = self.recorder
        rec.record_transformation_run_start.assert_called_once()
        assert rec.record_transformation_run_start.call_args[0][0] == "run-7"
        rec.record_transformation_run_end.assert_called_once()
        run_id, report = rec.record_transformation_run_end.call_args[0]
        assert run_id == "run-7"
        assert report.status == "success"

    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_recorded_start_logs_nothing(
        self, mock_run: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        cfg = _make_config(trigger_now=True, pending_run_id="run-42")
        mock_run.return_value = _success_report(cfg)
        self.recorder.record_pipeline_run_start.return_value = (
            workspace_db.StartResult.RECORDED
        )
        client = MagicMock()
        client.report_pipeline_run.return_value = True

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            run = main._execute_pipeline(cfg, datetime.now(UTC), client)

        # A box: the database is workspace-api's own, which serves only
        # pending rows, so the start write lands and the run goes ahead as
        # it always did — the finished-run path is never taken.
        assert run.executed and run.run_id == "run-42"
        mock_run.assert_called_once()
        self.recorder.finished_pipeline_run.assert_not_called()
        assert "already finished" not in caplog.text
        statuses = [c.args[0].status for c in client.report_pipeline_run.call_args_list]
        assert statuses == ["running", "success"]

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_recorded_transformation_start_logs_nothing(
        self, mock_run: MagicMock, caplog: pytest.LogCaptureFixture
    ) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        client = MagicMock()
        client.report_transformation_run.return_value = True
        mock_run.return_value = _transformation_report()
        self.recorder.record_transformation_run_start.return_value = (
            workspace_db.StartResult.RECORDED
        )

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            main._execute_transformation(cfg, datetime.now(UTC), client, "manual")

        assert "already finished" not in caplog.text


class TestServedRunRunsOnce:
    """A run id executes at most once per worker database. A served Run-now
    id that already finished here (a standalone database: the run finished,
    its final report never reached the API) is not run a second time, where
    an append pipeline would load its rows twice. Its report goes to the API
    again instead; any other reason to run gets a fresh run."""

    RUN = "run-42"

    @pytest.fixture(autouse=True)
    def _setup(self, tmp_path: Path) -> Iterator[None]:
        config.PIPELINE_MAX_RETRIES = 0
        main._shutdown = False
        main._last_failure_at.clear()
        main._redelivery_logged.clear()
        self.recorder = mock_recorder()
        main._recorder = self.recorder
        self.client = MagicMock()
        self.client.report_pipeline_run.return_value = True
        self.client.report_transformation_run.return_value = True
        self.state_dir = tmp_path
        self.run = patch("dlt_worker.main.run_pipeline_isolated").start()
        self.run.side_effect = lambda cfg, **_: _success_report(cfg)
        self.t_run = patch("dlt_worker.main.run_transformation_isolated").start()
        self.t_run.return_value = _transformation_report()
        self.snapshot = patch("dlt_worker.main.trigger_snapshot").start()
        patch("dlt_worker.main.time.sleep").start()
        yield
        patch.stopall()
        main._recorder = None
        main._last_failure_at.clear()
        main._redelivery_logged.clear()
        main._creds_cache.clear()

    # --- pipelines ---

    def _stored(self, cfg: PipelineConfig) -> PipelineRunReport:
        stored = _success_report(cfg)
        stored.run_id = self.RUN
        stored.dlt_name = cfg.dlt_name
        return stored

    def _process(self, cfg: PipelineConfig, **trigger: Any) -> main._Tick:
        polled = PipelineTrigger(
            id=cfg.id,
            name=cfg.name,
            trigger_now=True,
            pending_run_id=self.RUN,
            **trigger,
        )
        main._creds_cache[cfg.name] = {}  # cached by an earlier poll
        tick = main._Tick()
        tick.polled = [polled]
        tick.state = SchedulerState.load(str(self.state_dir))
        main._process_file_pipeline(cfg, {cfg.name: polled}, tick, self.client)
        return tick

    def test_finished_row_is_not_run_again_but_reported_again(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        cfg = _make_config(name="orders", dlt_name="o_dlt")
        stored = self._stored(cfg)
        self.recorder.finished_pipeline_run.return_value = stored

        with (
            caplog.at_level(logging.WARNING, logger="dlt_worker.main"),
            patch("dlt_worker.main.telemetry.add_event") as event,
        ):
            tick = self._process(cfg)
            assert event.call_args_list[-1].args == (
                "run.already_finished",
                {
                    telemetry.ATTR_RUN_ID: self.RUN,
                    "dlt_worker.redelivered_from": "workspace_db",
                },
            )
            # The API missed it again: next tick, the same — logged once.
            self.client.report_pipeline_run.return_value = ReportResult.REJECTED
            self._process(cfg)
            self._process(cfg)

        self.run.assert_not_called()
        self.recorder.record_pipeline_run_start.assert_not_called()
        self.recorder.finished_pipeline_run.assert_called_with(self.RUN, "o_dlt")
        # The row is the record already: no local write over it, no running
        # mark; the report goes out once per tick, never retried in a tick.
        self.recorder.record_pipeline_run_end.assert_not_called()
        sent = [c.args[0] for c in self.client.report_pipeline_run.call_args_list]
        assert sent == [stored, stored, stored]
        assert caplog.text.count("run-42 has already finished") == 1
        # Its own tick booked it: no baseline, no success to chain on.
        assert tick.succeeded == set() and tick.pipeline_runs == {}
        assert tick.state is not None and main._state_key(cfg) not in tick.state
        self.snapshot.assert_not_called()

    def test_finished_row_reported_again_is_kept_while_the_api_is_down(self) -> None:
        cfg = _make_config(name="orders")
        self.recorder.finished_pipeline_run.return_value = self._stored(cfg)
        self.client.report_pipeline_run.return_value = False

        self._process(cfg)

        self.run.assert_not_called()
        self.client.report_pipeline_run.assert_called_once()  # one attempt
        entry = main._outbox.get(report_outbox.PIPELINE, self.RUN)
        assert entry is not None and entry.central and not entry.local

    def test_also_due_by_cron_runs_fresh_after_the_resend(self) -> None:
        """The stale id is satisfied by its report; the cron slot that is due
        as well is a run of its own, under a new id, booked as usual."""
        cfg = _make_config(name="orders", schedule="0 * * * *")
        stored = self._stored(cfg)
        self.recorder.finished_pipeline_run.return_value = stored

        tick = self._process(cfg)

        self.run.assert_called_once()
        ran = self.run.call_args.args[0]
        assert ran.pending_run_id == "" and not ran.trigger_now
        sent = [c.args[0] for c in self.client.report_pipeline_run.call_args_list]
        assert sent[0] is stored
        assert sent[1].run_id not in ("", self.RUN) and sent[1].status == "success"
        assert tick.pipeline_runs[cfg.id].run_id == sent[1].run_id
        assert cfg.id in tick.succeeded

    @pytest.mark.parametrize("owes_central", [True, False])
    def test_kept_final_report_is_sent_again_instead_of_running(
        self, owes_central: bool
    ) -> None:
        """The outbox still holds the run's final report: no start write, no
        run; the report goes out — to the API even when the entry no longer
        owed it, since the API serving the id as pending says it lacks it."""
        cfg = _make_config(name="orders")
        kept = self._stored(cfg)
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.PIPELINE, kept, local=True, central=owes_central
            )
        )
        self.recorder.record_pipeline_run_end.return_value = ReportResult.DELIVERED

        self._process(cfg)

        self.run.assert_not_called()
        self.recorder.record_pipeline_run_start.assert_not_called()
        self.recorder.finished_pipeline_run.assert_not_called()
        self.recorder.record_pipeline_run_end.assert_called_once_with(self.RUN, kept)
        self.client.report_pipeline_run.assert_called_once_with(kept)
        assert len(main._outbox) == 0

    def test_kept_final_report_stops_a_rerun_without_a_database(self) -> None:
        main._recorder = None
        cfg = _make_config(name="orders")
        kept = _failure_report(cfg)
        kept.run_id = self.RUN
        main._outbox.put(
            report_outbox.Entry(report_outbox.PIPELINE, kept, local=False, central=True)
        )

        self._process(cfg)

        self.run.assert_not_called()
        self.client.report_pipeline_run.assert_called_once_with(kept)

    def test_database_that_cannot_be_asked_holds_the_run_back(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Whether it ran is unknown: it is not run (it may have), nothing is
        sent, and the id comes round next tick."""
        cfg = _make_config(name="orders")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            self._process(cfg)

        self.run.assert_not_called()
        self.recorder.record_pipeline_run_start.assert_not_called()
        self.client.report_pipeline_run.assert_not_called()
        assert "not running it this tick" in caplog.text

    def test_unfinished_row_runs_as_always(self) -> None:
        """A box: the database is workspace-api's own and the API serves only
        pending rows, so the id has not finished and the run goes ahead
        under it, with its running mark, exactly as before."""
        cfg = _make_config(name="orders")
        self.recorder.record_pipeline_run_start.return_value = (
            workspace_db.StartResult.RECORDED
        )

        tick = self._process(cfg)

        self.run.assert_called_once()
        assert self.run.call_args.args[0].pending_run_id == self.RUN
        self.recorder.finished_pipeline_run.assert_called_once_with(self.RUN, "")
        statuses = [
            c.args[0].status for c in self.client.report_pipeline_run.call_args_list
        ]
        assert statuses == ["running", "success"]
        assert tick.pipeline_runs[cfg.id].run_id == self.RUN

    def test_start_write_over_a_row_finished_since_does_not_run(self) -> None:
        """The race left: something else finished the row between the check
        and the start write (workspace-api archives a deleted pipeline by
        failing its pending runs). Nothing runs, nothing is sent; the next
        tick's check deals with the id if it is served again."""
        cfg = _make_config(trigger_now=True, pending_run_id=self.RUN)
        self.recorder.record_pipeline_run_start.return_value = (
            workspace_db.StartResult.FINISHED
        )
        on_start = MagicMock()

        with patch("dlt_worker.main.telemetry.add_event") as event:
            run = main._execute_pipeline(
                cfg, datetime.now(UTC), self.client, on_start=on_start
            )

        assert run == main._PipelineRun(None, self.RUN, executed=False)
        self.run.assert_not_called()
        on_start.assert_not_called()
        self.client.report_pipeline_run.assert_not_called()
        self.recorder.record_pipeline_run_end.assert_not_called()
        assert "run.finished_meanwhile" in [c.args[0] for c in event.call_args_list]

    def test_running_row_is_held_back_never_run_twice(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A running row for a served id: this worker started it and its end
        never landed (the report dropped from the outbox, say). No live run
        is behind it, so it is the sweep's to fail and report — never run
        again. A cron slot due as well runs fresh."""
        cfg = _make_config(name="orders")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.STARTED
        )

        with (
            caplog.at_level(logging.WARNING, logger="dlt_worker.main"),
            patch("dlt_worker.main.telemetry.add_event") as event,
        ):
            self._process(cfg)
            self._process(cfg)

        self.run.assert_not_called()
        self.recorder.record_pipeline_run_start.assert_not_called()
        self.client.report_pipeline_run.assert_not_called()
        assert caplog.text.count("never recorded its end") == 1
        assert "run.already_started" in [c.args[0] for c in event.call_args_list]

        cron = _make_config(name="orders", schedule="0 * * * *")
        self._process(cron)
        self.run.assert_called_once()
        assert self.run.call_args.args[0].pending_run_id == ""

    def test_unreadable_database_and_also_due_runs_fresh(self) -> None:
        """Whether the Run-now ran is unknown, so it waits; the cron slot is
        a run of its own under a new id, and the Run-now stays served."""
        cfg = _make_config(name="orders", schedule="0 * * * *")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )

        with patch("dlt_worker.main.telemetry.add_event") as event:
            tick = self._process(cfg)

        self.run.assert_called_once()
        ran = self.run.call_args.args[0]
        assert ran.pending_run_id == "" and not ran.trigger_now
        run_id = tick.pipeline_runs[cfg.id].run_id
        assert run_id != self.RUN
        assert self.recorder.record_pipeline_run_start.call_args.args[0] == run_id
        assert "run.finished_check_failed" in [c.args[0] for c in event.call_args_list]

    # --- bounded waits ---

    def test_unreadable_id_is_given_up_after_the_bound(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A database that can never say whether the id ran holds its Run-now
        back for _SERVED_RUN_MAX_ATTEMPTS ticks, then the id is failed and
        reported once, with the reason — and never run."""
        cfg = _make_config(name="orders", dlt_name="o_dlt")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )

        for _ in range(main._SERVED_RUN_MAX_ATTEMPTS - 1):
            self._process(cfg)
        self.client.report_pipeline_run.assert_not_called()

        with (
            caplog.at_level(logging.ERROR, logger="dlt_worker.main"),
            patch("dlt_worker.main.telemetry.add_event") as event,
        ):
            self._process(cfg)
            for _ in range(3):
                self._process(cfg)

        self.run.assert_not_called()
        self.recorder.record_pipeline_run_start.assert_not_called()
        # Central only: the row may hold the real outcome.
        self.recorder.record_pipeline_run_end.assert_not_called()
        [sent] = [c.args[0] for c in self.client.report_pipeline_run.call_args_list]
        assert (sent.run_id, sent.status, sent.pipeline_id, sent.dlt_name) == (
            self.RUN,
            "failed",
            cfg.id,
            "o_dlt",
        )
        assert "could not say whether" in sent.error_message
        assert caplog.text.count("giving up on it") == 1
        assert "run.given_up" in [c.args[0] for c in event.call_args_list]
        # Asked no more once given up.
        assert (
            self.recorder.finished_pipeline_run.call_count
            == main._SERVED_RUN_MAX_ATTEMPTS
        )
        assert len(main._outbox) == 0

    def test_given_up_report_the_api_misses_is_kept_and_sent_again(self) -> None:
        cfg = _make_config(name="orders")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )
        self.client.report_pipeline_run.return_value = ReportResult.TRANSIENT
        for _ in range(main._SERVED_RUN_MAX_ATTEMPTS):
            self._process(cfg)

        entry = main._outbox.get(report_outbox.PIPELINE, self.RUN)
        assert entry is not None and entry.report.status == "failed"
        assert entry.central and not entry.local

        self.client.report_pipeline_run.return_value = ReportResult.DELIVERED
        main._flush_outbox(self.client)
        assert len(main._outbox) == 0
        self.run.assert_not_called()

    def test_unfinished_after_an_unreadable_tick_runs_under_its_id(self) -> None:
        """The wait ends as soon as the database answers: an id that has not
        run here runs under its own id."""
        cfg = _make_config(name="orders")
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )
        self._process(cfg)
        self.recorder.finished_pipeline_run.return_value = (
            workspace_db.RunLookup.NOT_FINISHED
        )
        self.recorder.record_pipeline_run_start.return_value = (
            workspace_db.StartResult.RECORDED
        )

        self._process(cfg)

        self.run.assert_called_once()
        assert self.run.call_args.args[0].pending_run_id == self.RUN
        assert main._served_waits == {}

    def test_resend_the_api_refuses_is_given_up_after_the_bound(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A rebuilt report workspace-api refuses for good comes back every
        tick the id is served: after _SERVED_RUN_MAX_ATTEMPTS refusals the id
        is failed and reported once instead, and then left alone."""
        cfg = _make_config(name="orders")
        stored = self._stored(cfg)
        self.recorder.finished_pipeline_run.return_value = stored
        sent: list[PipelineRunReport] = []

        def report(r: PipelineRunReport) -> ReportResult:
            sent.append(r)
            return ReportResult.REJECTED if r is stored else ReportResult.DELIVERED

        self.client.report_pipeline_run.side_effect = report

        with caplog.at_level(logging.ERROR, logger="dlt_worker.main"):
            for _ in range(main._SERVED_RUN_MAX_ATTEMPTS + 3):
                self._process(cfg)

        self.run.assert_not_called()
        assert sent[:-1] == [stored] * main._SERVED_RUN_MAX_ATTEMPTS
        failure = sent[-1]
        assert (failure.run_id, failure.status) == (self.RUN, "failed")
        assert "refused its final report 10 times" in failure.error_message
        assert caplog.text.count("giving up on it") == 1
        self.recorder.record_pipeline_run_end.assert_not_called()

    def test_refused_resend_without_a_database_is_never_run(self) -> None:
        """No database to rebuild from: the refused kept report leaves the
        outbox, and the next time the id is served it is given up — not
        run a second time."""
        main._recorder = None
        cfg = _make_config(name="orders")
        kept = _success_report(cfg)
        kept.run_id = self.RUN
        main._outbox.put(
            report_outbox.Entry(report_outbox.PIPELINE, kept, local=False, central=True)
        )
        self.client.report_pipeline_run.side_effect = [
            ReportResult.REJECTED,
            ReportResult.DELIVERED,
        ]

        self._process(cfg)
        assert len(main._outbox) == 0
        self._process(cfg)
        self._process(cfg)

        self.run.assert_not_called()
        sent = [c.args[0] for c in self.client.report_pipeline_run.call_args_list]
        assert [r.status for r in sent] == ["success", "failed"]

    def test_given_up_transformation_report(self) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        self.recorder.finished_transformation_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )
        self.client.get_transformation_configs.return_value = [cfg]

        for _ in range(main._SERVED_RUN_MAX_ATTEMPTS + 1):
            main._run_due_transformations(self.client, set(), tick=main._Tick())

        self.t_run.assert_not_called()
        [sent] = [
            c.args[0] for c in self.client.report_transformation_run.call_args_list
        ]
        assert (sent.run_id, sent.status, sent.transformation_id) == (
            "run-7",
            "failed",
            cfg.id,
        )

    # --- transformations ---

    def _t_stored(self) -> TransformationRunReport:
        stored = _transformation_report("failed")
        stored.run_id = "run-7"
        return stored

    def test_finished_transformation_is_not_run_again_but_reported_again(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        stored = self._t_stored()
        self.recorder.finished_transformation_run.return_value = stored
        self.client.get_transformation_configs.return_value = [cfg]
        tick = main._Tick()

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            main._run_due_transformations(self.client, set(), tick=tick)

        self.t_run.assert_not_called()
        self.recorder.record_transformation_run_start.assert_not_called()
        self.client.report_transformation_run.assert_called_once_with(stored)
        assert tick.transformation_runs == {}
        assert "Transformation run run-7 has already finished" in caplog.text

    def test_finished_transformation_also_chained_runs_fresh(self) -> None:
        """Its pipeline succeeded this tick: the chain is a run of its own,
        not the stale Run-now's outcome."""
        cfg = _make_tconfig(
            trigger_now=True, pending_run_id="run-7", trigger_after_pipeline_id=P1
        )
        stored = self._t_stored()
        self.recorder.finished_transformation_run.return_value = stored
        self.client.get_transformation_configs.return_value = [cfg]

        with patch.object(
            main, "_execute_transformation", wraps=main._execute_transformation
        ) as execute:
            main._run_due_transformations(self.client, {P1})

        execute.assert_called_once()
        assert execute.call_args.args[3] == "chained"
        self.t_run.assert_called_once()
        assert self.t_run.call_args.args[0].pending_run_id == ""
        sent = [c.args[0] for c in self.client.report_transformation_run.call_args_list]
        assert sent[0] is stored
        assert sent[1].run_id not in ("", "run-7") and sent[1].status == "success"

    def test_kept_transformation_report_is_sent_again_instead_of_running(
        self,
    ) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        kept = self._t_stored()
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.TRANSFORMATION, kept, local=False, central=True
            )
        )
        self.client.get_transformation_configs.return_value = [cfg]

        main._run_due_transformations(self.client, set())

        self.t_run.assert_not_called()
        self.recorder.record_transformation_run_start.assert_not_called()
        self.client.report_transformation_run.assert_called_once_with(kept)

    def test_transformation_start_over_a_row_finished_since(self) -> None:
        cfg = _make_tconfig(trigger_now=True, pending_run_id="run-7")
        self.recorder.record_transformation_run_start.return_value = (
            workspace_db.StartResult.FINISHED
        )
        self.client.get_transformation_configs.return_value = [cfg]
        on_start = MagicMock()

        report = main._execute_transformation(
            cfg, datetime.now(UTC), self.client, "manual", on_start=on_start
        )

        assert report is None
        self.t_run.assert_not_called()
        on_start.assert_not_called()
        self.client.report_transformation_run.assert_not_called()

        # And through the phase: nothing is booked into the tick.
        tick = main._Tick()
        main._run_due_transformations(self.client, set(), tick=tick)
        assert tick.transformation_runs == {}
        self.t_run.assert_not_called()


class _Clock:
    """A wall clock the test advances: stands in for main._utcnow, and a
    pipeline "run" moves it forward by its duration."""

    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        return self.at

    def run_for(self, cfg: PipelineConfig, minutes: int) -> PipelineRunReport:
        report = PipelineRunReport(
            pipeline_id=cfg.id,
            status="success",
            started_at=self.at.isoformat(),
            completed_at="",
        )
        self.at += timedelta(minutes=minutes)
        report.completed_at = self.at.isoformat()
        return report


class TestRunStartedAt:
    """Pipelines in one tick run one after another, so the tick's start
    time is NOT a run's start time. A run queued behind a long one must
    record when it actually began — otherwise its duration is inflated and
    the stuck-run sweep (which ages rows from started_at) can fail a short,
    healthy run. The schedule baseline, on the other hand, stays the tick
    time, or a schedule drifts later every run."""

    @pytest.fixture(autouse=True)
    def _files_mode(self, tmp_path: Path) -> Any:
        self.checkout = tmp_path / "checkout"
        (self.checkout / "pipelines").mkdir(parents=True)
        self.state_dir = tmp_path / "state"
        self.state_dir.mkdir()
        config.PIPELINES_DIR = str(self.checkout)
        config.DLT_STATE_DIR = str(self.state_dir)
        config.AGE_KEY_FILE = ""
        config.PIPELINE_MAX_RETRIES = 0
        main._shutdown = False
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()
        self.recorder = mock_recorder()
        main._recorder = self.recorder
        self.clock = _Clock(datetime(2026, 1, 1, 10, 0, 5, tzinfo=UTC))
        with patch("dlt_worker.main._utcnow", self.clock):
            yield
        main._recorder = None
        config.PIPELINES_DIR = ""
        config.AGE_KEY_FILE = ""
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()

    def _client(self, polled: list[PipelineTrigger]) -> MagicMock:
        client = MagicMock()
        client.try_get_pipeline_triggers.return_value = polled
        client.report_pipeline_run.return_value = True
        return client

    def _starts(self, client: MagicMock) -> dict[str, dict[str, str]]:
        """started_at per pipeline, as each of the three writes saw it."""
        out: dict[str, dict[str, str]] = {}
        for call in self.recorder.record_pipeline_run_start.call_args_list:
            _, pid, at = call[0]
            out.setdefault(pid, {})["local"] = at.isoformat()
        for call in client.report_pipeline_run.call_args_list:
            r = call[0][0]
            out.setdefault(r.pipeline_id, {})[r.status] = r.started_at
        return out

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_queued_run_stamps_its_own_start(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        _write_pipeline_yaml(self.checkout, "a_long.yaml", P1, schedule=None)
        _write_pipeline_yaml(self.checkout, "b_short.yaml", P2, schedule=None)
        durations = {P1: 20, P2: 1}
        mock_run.side_effect = lambda cfg, **_: self.clock.run_for(
            cfg, durations[cfg.id]
        )
        client = self._client(
            [
                _make_trigger(id=P1, trigger_now=True, pending_run_id="r1"),
                _make_trigger(id=P2, trigger_now=True, pending_run_id="r2"),
            ]
        )

        main._run_due_pipelines(client)

        tick = "2026-01-01T10:00:05+00:00"
        after_long = "2026-01-01T10:20:05+00:00"
        starts = self._starts(client)
        # Local start row, central "running" mark and central final report
        # all carry the same, real start time.
        assert starts[P1] == {"local": tick, "running": tick, "success": tick}
        assert starts[P2] == {
            "local": after_long,
            "running": after_long,
            "success": after_long,
        }

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_final_report_carries_run_start_across_retries(
        self,
        mock_run: MagicMock,
        mock_snapshot: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The central final report is an upsert on the run's one identity;
        the local end write never touches started_at. So the final report
        must carry the run's start too, not its last attempt's — or the two
        stores disagree about the same run."""
        config.PIPELINE_MAX_RETRIES = 1
        monkeypatch.setattr(config, "PIPELINE_RETRY_BASE_DELAY", 0)
        _write_pipeline_yaml(self.checkout, "a.yaml", P1, schedule=None)
        attempts = iter(["failed", "success"])

        def attempt(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            report = self.clock.run_for(cfg, 5)
            report.status = next(attempts)
            return report

        mock_run.side_effect = attempt
        client = self._client([_make_trigger(id=P1, trigger_now=True)])

        with patch("dlt_worker.main._refresh_config", return_value=True):
            main._run_due_pipelines(client)

        final = client.report_pipeline_run.call_args_list[-1][0][0]
        assert final.status == "success"
        assert final.started_at == "2026-01-01T10:00:05+00:00"
        assert final.completed_at == "2026-01-01T10:10:05+00:00"

    @patch("dlt_worker.main.trigger_snapshot")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_schedule_baseline_stays_the_tick_time(
        self, mock_run: MagicMock, mock_snapshot: MagicMock
    ) -> None:
        """An hourly pipeline queued behind a 20-minute one keeps firing on
        the hour: its last_run_at is the tick that admitted it, not the
        moment it got its turn."""
        _write_pipeline_yaml(self.checkout, "a_long.yaml", P1, schedule="0 * * * *")
        _write_pipeline_yaml(self.checkout, "b_hourly.yaml", P2, schedule="0 * * * *")
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/a_long", datetime(2026, 1, 1, 9, 0, 5, tzinfo=UTC))
        state.record("dlt/b_hourly", datetime(2026, 1, 1, 9, 0, 5, tzinfo=UTC))
        durations = {P1: 20, P2: 1}
        mock_run.side_effect = lambda cfg, **_: self.clock.run_for(
            cfg, durations[cfg.id]
        )
        client = self._client([_make_trigger(id=P1), _make_trigger(id=P2)])

        main._run_due_pipelines(client)  # 10:00:05 tick: both fire

        tick = datetime(2026, 1, 1, 10, 0, 5, tzinfo=UTC)
        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/b_hourly") == tick
        # ...while the run itself records its real start.
        assert self.recorder.record_pipeline_run_start.call_args_list[1][0][
            2
        ] == tick + timedelta(minutes=20)

        # 10:59:30 — not due yet; 11:00:10 — due again, on the hour.
        mock_run.reset_mock()
        self.clock.at = datetime(2026, 1, 1, 10, 59, 30, tzinfo=UTC)
        assert main._run_due_pipelines(client) == set()
        mock_run.assert_not_called()

        self.clock.at = datetime(2026, 1, 1, 11, 0, 10, tzinfo=UTC)
        assert main._run_due_pipelines(client) == {P1, P2}

    @patch("dlt_worker.main.run_transformation_isolated")
    def test_transformation_stamps_its_own_start(self, mock_run: MagicMock) -> None:
        """Transformations run after every pipeline of the tick and one
        after another as well — same rule, and the final report agrees
        with the local row."""
        t1 = _make_tconfig(id="t1", trigger_now=True)
        t2 = _make_tconfig(id="t2", trigger_now=True)
        client = MagicMock()
        client.get_transformation_configs.return_value = [t1, t2]
        client.report_transformation_run.return_value = True

        def run(cfg: TransformationConfig, **_: Any) -> TransformationRunReport:
            report = _transformation_report()
            report.transformation_id = cfg.id
            self.clock.at += timedelta(minutes=30)
            return report

        mock_run.side_effect = run

        main._run_due_transformations(client, succeeded_pipelines=set())

        rec = self.recorder.record_transformation_run_start.call_args_list
        assert [c[0][2] for c in rec] == [
            datetime(2026, 1, 1, 10, 0, 5, tzinfo=UTC),
            datetime(2026, 1, 1, 10, 30, 5, tzinfo=UTC),
        ]
        reported = [
            c[0][0].started_at for c in client.report_transformation_run.call_args_list
        ]
        assert reported == [
            "2026-01-01T10:00:05+00:00",
            "2026-01-01T10:30:05+00:00",
        ]


class TestConfigureLogging:
    """_configure_logging must win over dlt's root-logger setup.

    Importing dlt installs a root StreamHandler and sets the root level to
    WARNING. A plain logging.basicConfig(level=INFO) is then a no-op (a handler
    already exists), so the worker's INFO logs (startup, "Running pipeline",
    outcomes) were silently dropped and only ERRORs reached Loki. This guards
    the force=True fix.
    """

    def _reset_root(self) -> tuple[int, list[Any]]:
        root = logging.getLogger()
        saved = (root.level, root.handlers[:])
        return saved

    def _restore_root(self, saved: tuple[int, list[Any]]) -> None:
        root = logging.getLogger()
        root.setLevel(saved[0])
        root.handlers[:] = saved[1]

    def test_info_flows_despite_preexisting_warning_root(self) -> None:
        saved = self._reset_root()
        try:
            # Simulate what `import dlt` leaves behind: a root handler + WARNING.
            root = logging.getLogger()
            root.handlers[:] = [logging.StreamHandler()]
            root.setLevel(logging.WARNING)

            # A plain basicConfig would be a no-op here (handler present) —
            # root stays WARNING and INFO is disabled. Confirm that baseline...
            logging.basicConfig(level=logging.INFO)
            assert root.level == logging.WARNING
            assert not logging.getLogger("dlt_worker.main").isEnabledFor(logging.INFO)

            # ...then _configure_logging (force=True) must re-own it at INFO.
            main._configure_logging()
            assert root.level == logging.INFO
            assert logging.getLogger("dlt_worker.main").isEnabledFor(logging.INFO)
        finally:
            self._restore_root(saved)


class TestStaleSweepNeverOverlapsARun:
    """workspace_db.finalize_stale_runs fails every `running` row older than
    2 hours, while a run may legitimately take 6 h per attempt. That is safe
    only because the sweep never runs while this worker has a run in flight:
    it runs on the poll-loop thread, at startup and between ticks — never
    from another thread, never inside a tick. Pin that."""

    def test_sweep_only_between_ticks_on_the_loop_thread(self) -> None:
        loop_thread = threading.get_ident()
        events: list[str] = []
        recorder = mock_recorder()

        def sweep(_exclude: Any) -> tuple[list[Any], list[Any]]:
            assert threading.get_ident() == loop_thread
            events.append("sweep")
            return [], []

        recorder.finalize_stale_runs.side_effect = sweep

        def claim(_exclude: Any, _cancels: Any) -> tuple[list[Any], list[Any]]:
            assert threading.get_ident() == loop_thread
            events.append("claim")
            return [], []

        recorder.claim_orphaned_runs.side_effect = claim

        def tick(_client: Any) -> None:
            events.append("tick")
            if events.count("tick") == 3:
                main._shutdown = True

        main._shutdown = False
        with (
            patch.object(main.config, "load"),
            patch.object(main.config, "POLL_INTERVAL_SECONDS", 0),
            patch.object(main, "_configure_logging"),
            patch.object(main.telemetry, "setup"),
            patch.object(main.workspace_db, "from_env", return_value=recorder),
            patch.object(main.signal, "signal"),
            patch.object(main, "start_health_server"),
            # Due on every iteration: the most a sweep can ever fire.
            patch.object(main, "_STALE_SWEEP_INTERVAL", 0),
            patch.object(main, "_tick", side_effect=tick),
        ):
            try:
                main.run()
            finally:
                main._shutdown = False
                main._recorder = None

        # Startup fails every running row (claim, no age margin); between
        # ticks only the 2 h sweep runs.
        assert events == ["claim", "tick", "sweep", "tick", "sweep", "tick", "sweep"]


class TestFinalizeOrphanedRunsAtStartup:
    """A restarted worker has nothing in flight, so every `running` pipeline
    and transformation row is a dead run: failed at once (not after the 2 h
    margin — a dead `running` row swallows every Run now meanwhile), then
    reported through the normal report path so the central row and the
    API's usual failure notification follow."""

    @staticmethod
    def _claimed() -> tuple[list[PipelineRunReport], list[TransformationRunReport]]:
        return (
            [
                PipelineRunReport(
                    pipeline_id=P1,
                    status="failed",
                    started_at="2026-01-01T00:00:00+00:00",
                    completed_at="2026-01-01T00:10:00+00:00",
                    error_message="worker restarted mid-run",
                    run_id="pr-1",
                )
            ],
            [
                TransformationRunReport(
                    transformation_id="t1",
                    status="failed",
                    started_at="2026-01-01T00:00:00+00:00",
                    completed_at="2026-01-01T00:10:00+00:00",
                    error_message="worker restarted mid-run",
                    run_id="tr-1",
                )
            ],
        )

    def test_claimed_runs_are_reported_once_each(self) -> None:
        main._recorder = mock_recorder()
        pipelines, transformations = self._claimed()
        main._recorder.claim_orphaned_runs.return_value = (pipelines, transformations)
        client = MagicMock()
        client.report_pipeline_run.return_value = True
        client.report_transformation_run.return_value = True
        try:
            main._finalize_orphans(client)
        finally:
            main._recorder = None

        client.report_pipeline_run.assert_called_once_with(pipelines[0])
        client.report_transformation_run.assert_called_once_with(transformations[0])

    def test_an_unreachable_api_does_not_hold_startup(self) -> None:
        """One attempt each: the local row is already failed (where this is
        the API's database, that IS the API's row) — a miss costs the
        notification, or, with a standalone store, the central row's
        freshness. Retrying with sleeps would delay the first tick."""
        main._recorder = mock_recorder()
        main._recorder.claim_orphaned_runs.return_value = self._claimed()
        client = MagicMock()
        client.report_pipeline_run.return_value = False
        client.report_transformation_run.return_value = False
        with patch.object(main.time, "sleep") as sleep:
            try:
                main._finalize_orphans(client)
            finally:
                main._recorder = None

        assert client.report_pipeline_run.call_count == 1
        assert client.report_transformation_run.call_count == 1
        sleep.assert_not_called()

    def test_no_recorder_nothing_to_claim(self) -> None:
        main._recorder = None
        client = MagicMock()
        main._finalize_orphans(client)
        client.report_pipeline_run.assert_not_called()
        client.report_transformation_run.assert_not_called()

    def test_runs_are_failed_before_the_workflow_runs(self) -> None:
        """A workflow step's run is failed (and reported) before the workflow
        run's final report goes out, so when the workflow-failed
        notification lands the step's linked run already reads `failed`
        — never a failed step pointing at a run still `running`."""
        events: list[str] = []
        recorder = mock_recorder()
        recorder.claim_orphaned_runs.side_effect = lambda _exclude, _cancels: (
            events.append("claim") or self._claimed()
        )

        def report(_r: Any) -> bool:
            events.append("report run")
            return True

        main._shutdown = True  # stop before the first tick
        with (
            patch.object(main.config, "load"),
            patch.object(main, "_configure_logging"),
            patch.object(main.telemetry, "setup"),
            patch.object(main.workspace_db, "from_env", return_value=recorder),
            patch.object(main.signal, "signal"),
            patch.object(main, "start_health_server"),
            patch.object(main.APIClient, "report_pipeline_run", side_effect=report),
            patch.object(
                main.APIClient, "report_transformation_run", side_effect=report
            ),
            patch.object(
                main,
                "_finalize_orphaned_workflow_runs",
                side_effect=lambda *_: events.append("workflow orphans"),
            ),
        ):
            try:
                main.run()
            finally:
                main._shutdown = False
                main._recorder = None

        assert events == ["claim", "report run", "report run", "workflow orphans"]
        recorder.finalize_stale_runs.assert_not_called()


class TestServedDestinationReachesTheRun:
    """The poll's credentialDestination is put on the config whether the
    credentials come from the file or the poll, and a retry refreshes it."""

    def test_resolve_credentials_takes_it_for_file_credentials(self) -> None:
        dest = {"source_type": "filesystem", "bucket_url": "s3://b/"}
        cfg = _make_config(id=P1, has_file_credentials=True)
        trigger = _make_trigger(id=P1)
        trigger.credential_destination = dest
        assert main._resolve_credentials(cfg, [trigger]) is None
        assert cfg.served_destination == dest

    @patch("dlt_worker.main.time.sleep")
    @patch("dlt_worker.main.run_pipeline_isolated")
    def test_retry_refreshes_it(
        self, mock_run: MagicMock, mock_sleep: MagicMock
    ) -> None:
        new = {"source_type": "filesystem", "bucket_url": "s3://new/"}
        cfg = _make_config(id=P1, has_file_credentials=True)
        trigger = _make_trigger(id=P1)
        trigger.credential_destination = new
        client = MagicMock()
        client.try_get_pipeline_triggers.return_value = [trigger]
        seen: list[Any] = []

        def run(c: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(c.served_destination)
            return _failure_report(c)

        mock_run.side_effect = run
        fresh = _make_config(id=P1, has_file_credentials=True)
        with (
            patch("dlt_worker.main._reload_definition", return_value=fresh),
            patch.object(config, "PIPELINE_MAX_RETRIES", 2),
        ):
            main._run_with_retry(cfg, "local-1", client)
        assert len(seen) == 3
        assert seen[0] is None
        assert seen[-1] == new


class TestDestinationCache:
    def setup_method(self) -> None:
        main._dest_cache.clear()

    def teardown_method(self) -> None:
        main._dest_cache.clear()

    def test_outage_uses_the_last_served_destination(self) -> None:
        dest = {"source_type": "filesystem", "bucket_url": "s3://b/"}
        main._dest_cache["test-pipeline"] = dest
        cfg = _make_config(id=P1, has_file_credentials=True)
        assert main._resolve_credentials(cfg, None) is None
        assert cfg.served_destination == dest

    def test_a_poll_that_does_not_list_the_pipeline_vouches_for_nothing(self) -> None:
        main._dest_cache["test-pipeline"] = {
            "source_type": "filesystem",
            "bucket_url": "s3://b/",
        }
        cfg = _make_config(id=P1, has_file_credentials=True)
        main._resolve_credentials(cfg, [_make_trigger(id="other")])
        assert cfg.served_destination is None


@pytest.mark.parametrize(
    "display",
    [
        "orders",
        "Sales 2026",
        "merge-0.27-check",
        "50%",
        "a{b}",
        "CON",
        "trailing ",
        "a/b",
        'quo"te',
        "x" * 300,
        "Objednávky",
    ],
)
def test_the_poll_check_derives_the_dlt_name_the_run_uses(display: str) -> None:
    """The poll loop's copy of the fallback must name what the run uses."""
    from dlt_worker.pipeline_runner import dlt_pipeline_name

    cfg = _make_config(id=P1, name="orders", display_name=display, dlt_name="")
    assert main._derived_dlt_name(cfg, P1) == dlt_pipeline_name(cfg)


class TestUndeliveredFinalReports:
    """2026-12-25: a node memory stall cut the worker off from workspace-api
    and from Postgres; a dbt run failed, the worker knew it, and neither the
    end write nor the reports got through, so the run stayed ``running``.
    Every final report is now kept on the worker's volume before either write
    is tried, sent again at startup and every tick until it lands or is
    refused for good, and the startup claim and the stale sweep leave it
    alone meanwhile."""

    RUN = "11111111-2222-4333-8444-555555555555"

    @pytest.fixture(autouse=True)
    def _setup(self, tmp_path: Path) -> Any:
        config.PIPELINE_MAX_RETRIES = 0
        main._shutdown = False
        self.state = tmp_path / "dlt-state"
        config.DLT_STATE_DIR = str(self.state)
        main._outbox = report_outbox.ReportOutbox.in_state_dir(str(self.state))
        self.recorder = mock_recorder()
        self.recorder.record_transformation_run_end.return_value = (
            ReportResult.TRANSIENT
        )
        self.recorder.record_pipeline_run_end.return_value = ReportResult.TRANSIENT
        self.recorder.claim_orphaned_runs.return_value = ([], [])
        self.recorder.orphaned_workflow_runs.return_value = []
        main._recorder = self.recorder
        with patch("dlt_worker.main.time.sleep"):
            yield
        main._recorder = None

    def _files(self) -> list[str]:
        directory = self.state / report_outbox.DIRNAME
        return sorted(p.name for p in directory.iterdir()) if directory.exists() else []

    def _cut_off_transformation(self) -> TransformationRunReport:
        """A transformation that fails while neither store answers."""
        cfg = _make_tconfig(trigger_now=True, pending_run_id=self.RUN)
        client = MagicMock()
        client.report_transformation_run.return_value = ReportResult.TRANSIENT
        with patch(
            "dlt_worker.main.run_transformation_isolated",
            return_value=_transformation_report("failed"),
        ):
            report = main._execute_transformation(
                cfg, datetime.now(UTC), client, "manual"
            )
        assert client.report_transformation_run.call_count == (
            main._CENTRAL_REPORT_ATTEMPTS
        )
        assert report is not None
        return report

    def test_the_outcome_survives_a_restart_and_closes_the_run(self) -> None:
        report = self._cut_off_transformation()
        assert self._files() == [f"transformation-{self.RUN}.json"]

        # The pod restarts: a new process, the same volume.
        main._outbox = report_outbox.ReportOutbox()
        main._open_outbox()
        assert main._outbox.run_ids() == {self.RUN}

        # Both stores are back by the time the new worker starts.
        self.recorder.record_transformation_run_end.reset_mock()
        self.recorder.record_transformation_run_end.return_value = (
            ReportResult.DELIVERED
        )
        client = MagicMock()
        client.report_transformation_run.return_value = ReportResult.DELIVERED
        main._flush_outbox(client)
        main._finalize_orphans(client)

        self.recorder.record_transformation_run_end.assert_called_once()
        run_id, written = self.recorder.record_transformation_run_end.call_args[0]
        assert (run_id, written.status) == (self.RUN, "failed")
        [sent] = [c[0][0] for c in client.report_transformation_run.call_args_list]
        assert sent == report
        assert sent.error_message == report.error_message  # the real outcome
        assert self._files() == []
        assert len(main._outbox) == 0

    def test_startup_claim_leaves_a_kept_run_alone(self) -> None:
        """Still cut off at startup: the run's row reads ``running``, but it
        is not dead — its real report is kept. "Worker restarted mid-run"
        would be a false guess (and a false notification)."""
        self._cut_off_transformation()
        client = MagicMock()
        client.report_transformation_run.return_value = ReportResult.TRANSIENT

        main._flush_outbox(client)
        main._finalize_orphans(client)

        no = workspace_db.NO_CANCELS
        self.recorder.workflow_cancels.assert_called_once_with({self.RUN})
        self.recorder.claim_orphaned_runs.assert_called_once_with({self.RUN}, no)
        self.recorder.orphaned_workflow_runs.assert_called_once_with({self.RUN}, no)
        assert main._outbox.run_ids() == {self.RUN}

    def test_resent_every_tick_until_it_lands(self) -> None:
        self._cut_off_transformation()
        down = MagicMock()
        down.report_transformation_run.return_value = ReportResult.TRANSIENT
        for _ in range(3):
            main._flush_outbox(down)
        assert down.report_transformation_run.call_count == 3
        assert main._outbox.run_ids() == {self.RUN}

        # The database comes back first: written once, never again.
        self.recorder.record_transformation_run_end.return_value = (
            ReportResult.DELIVERED
        )
        main._flush_outbox(down)
        main._flush_outbox(down)
        written = self.recorder.record_transformation_run_end.call_count
        [entry] = main._outbox.entries()
        assert (entry.local, entry.central) == (False, True)

        up = MagicMock()
        up.report_transformation_run.return_value = ReportResult.DELIVERED
        main._flush_outbox(up)
        main._flush_outbox(up)
        up.report_transformation_run.assert_called_once()
        assert self.recorder.record_transformation_run_end.call_count == written
        assert self._files() == []

    def test_a_report_rejected_for_good_is_not_sent_again(self) -> None:
        """NotFound (the transformation was deleted meanwhile): the same
        report fails the same way every time, so the outbox lets it go."""
        self._cut_off_transformation()
        self.recorder.record_transformation_run_end.return_value = (
            ReportResult.DELIVERED
        )
        client = MagicMock()
        client.report_transformation_run.return_value = ReportResult.REJECTED

        main._flush_outbox(client)
        main._flush_outbox(client)

        client.report_transformation_run.assert_called_once()
        assert self._files() == []

    def test_a_row_the_database_refuses_still_gets_its_central_report(self) -> None:
        self._cut_off_transformation()
        self.recorder.record_transformation_run_end.return_value = ReportResult.REJECTED
        client = MagicMock()
        client.report_transformation_run.return_value = ReportResult.TRANSIENT
        main._flush_outbox(client)
        main._flush_outbox(client)
        # The run's own write and the first flush's; never again after the
        # refusal, while the central report is still sent every flush.
        assert self.recorder.record_transformation_run_end.call_count == 2
        assert client.report_transformation_run.call_count == 2
        [entry] = main._outbox.entries()
        assert (entry.local, entry.central) == (False, True)

    def test_a_pipeline_run_is_kept_too(self) -> None:
        cfg = _make_config(trigger_now=True, pending_run_id=self.RUN)
        client = MagicMock()
        client.report_pipeline_run.return_value = ReportResult.TRANSIENT
        with patch(
            "dlt_worker.main.run_pipeline_isolated",
            return_value=_success_report(cfg),
        ):
            main._execute_pipeline(cfg, datetime.now(UTC), client)
        assert self._files() == [f"pipeline-{self.RUN}.json"]

    def test_one_miss_per_store_per_flush(self) -> None:
        """When the API is down, every other report would fail the same way,
        each after its own timeout: the flush stops trying it."""
        for n in range(3):
            main._outbox.put(
                report_outbox.Entry(
                    report_outbox.PIPELINE,
                    PipelineRunReport(
                        pipeline_id=P1,
                        status="success",
                        started_at="",
                        completed_at="",
                        run_id=f"run-{n}",
                    ),
                    local=True,
                    central=True,
                )
            )
        client = MagicMock()
        client.report_pipeline_run.return_value = ReportResult.TRANSIENT

        main._flush_outbox(client)

        assert client.report_pipeline_run.call_count == 1
        assert self.recorder.record_pipeline_run_end.call_count == 1
        assert len(main._outbox) == 3

    def test_the_stale_sweep_reports_what_it_fails(self) -> None:
        """Failed in SQL alone, a stale row raised no notification; it is now
        reported like the startup claim's, and kept if the API is down."""
        stale = PipelineRunReport(
            pipeline_id=P1,
            status="failed",
            started_at="2026-12-25T00:00:00+00:00",
            completed_at="2026-12-25T02:00:00+00:00",
            error_message="worker restarted mid-run",
            run_id="stale-1",
        )
        self.recorder.finalize_stale_runs.return_value = ([stale], [])
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.PIPELINE,
                PipelineRunReport(
                    pipeline_id=P1,
                    status="success",
                    started_at="",
                    completed_at="",
                    run_id="kept-1",
                ),
                local=True,
                central=True,
            )
        )
        client = MagicMock()
        client.report_pipeline_run.return_value = ReportResult.TRANSIENT

        main._sweep_stale_runs(client)

        self.recorder.finalize_stale_runs.assert_called_once_with({"kept-1"})
        client.report_pipeline_run.assert_called_once_with(stale)
        [entry] = [e for e in main._outbox.entries() if e.run_id == "stale-1"]
        assert (entry.local, entry.central) == (False, True)

        client.report_pipeline_run.return_value = ReportResult.DELIVERED
        main._flush_outbox(client)
        assert main._outbox.run_ids() == {"kept-1"}  # its local write still owed

    def test_one_report_that_keeps_failing_does_not_block_the_rest(self) -> None:
        """The API is up but keeps failing one report with an error it does
        not call permanent (``internal``, say). The flush still stops at the
        first miss, but that report was just tried, so the next flush tries
        the others first: they land, and the poison one is still sent."""

        def report(n: int) -> PipelineRunReport:
            return PipelineRunReport(
                pipeline_id=P1,
                status="success",
                started_at="",
                completed_at="",
                run_id=f"run-{n}",
            )

        for n in range(3):
            main._outbox.put(
                report_outbox.Entry(
                    report_outbox.PIPELINE, report(n), local=False, central=True
                )
            )
        client = MagicMock()
        client.report_pipeline_run.side_effect = lambda r: (
            ReportResult.TRANSIENT if r.run_id == "run-0" else ReportResult.DELIVERED
        )

        for _ in range(3):
            main._flush_outbox(client)

        assert main._outbox.run_ids() == {"run-0"}
        sent = [c[0][0].run_id for c in client.report_pipeline_run.call_args_list]
        assert sent.count("run-0") >= 2  # still sent, every turn it gets

    def test_a_report_that_cannot_be_sent_does_not_stop_the_flush(self) -> None:
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.PIPELINE,
                PipelineRunReport(
                    pipeline_id=P1,
                    status="success",
                    started_at="",
                    completed_at="",
                    run_id="run-x",
                ),
                local=False,
                central=True,
            )
        )
        client = MagicMock()
        client.report_pipeline_run.side_effect = RuntimeError("bug")

        main._flush_outbox(client)  # does not raise

        assert main._outbox.run_ids() == {"run-x"}

    def test_step_runs_go_before_their_workflows_report(self) -> None:
        """Both never tried (the last flush's turn ended before them): the
        step's run row is updated before the workflow notification names it."""
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.WORKFLOW,
                WorkflowRunReport(
                    run_id="wr-1",
                    workflow_id="w1",
                    status="failed",
                    trigger="schedule",
                    started_at="",
                ),
                local=False,
                central=True,
                saved_at=1.0e12,
            )
        )
        main._outbox.put(
            report_outbox.Entry(
                report_outbox.PIPELINE,
                PipelineRunReport(
                    pipeline_id=P1,
                    status="failed",
                    started_at="",
                    completed_at="",
                    run_id="pr-1",
                ),
                local=False,
                central=True,
                saved_at=1.0e12 + 1,
            )
        )
        assert [e.run_id for e in main._outbox.due()] == ["pr-1", "wr-1"]


def test_should_run_refuses_a_schedule_only_croniter_takes() -> None:
    """A schedule workspace-api refuses never fires, though croniter reads it."""
    cfg = _make_config(schedule="@hourly", last_run_at=None)
    assert _should_run(cfg, datetime.now(UTC)) is False


def test_should_run_refuses_a_plus_sign() -> None:
    """workspace-api refuses "+5" since 0.108.0 (the Console never took it):
    a row stored with it earlier is not due, never read as "5"."""
    now = datetime(2025, 6, 1, 12, 6, 0, tzinfo=UTC)
    cfg = _make_config(
        schedule="+5 * * * *",
        last_run_at=datetime(2025, 6, 1, 11, 0, 0, tzinfo=UTC),
    )
    assert _should_run(cfg, now) is False
