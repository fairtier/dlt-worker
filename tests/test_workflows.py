"""Tests for running linear workflows (main._run_due_workflows and friends).

A workflow step runs its pipeline or transformation through exactly the
code path of a standalone run; these tests pin the workflow-level contract
on top: due evaluation, step order, stop-on-failure, the report sequence,
and that nothing runs twice in one tick.
"""

from __future__ import annotations

import copy
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from dlt_worker import (
    config,
    main,
    report_outbox,
    run_isolation,
    telemetry,
    workspace_db,
)
from dlt_worker.api_client import (
    PipelineConfig,
    PipelineRunReport,
    PipelineTrigger,
    ReportResult,
    TransformationConfig,
    TransformationRunReport,
    WorkflowConfig,
    WorkflowReportAnswer,
    WorkflowRunReport,
    WorkflowStepConfig,
    WorkflowStepRunReport,
)
from dlt_worker.report_outbox import Entry
from dlt_worker.scheduler_state import SchedulerState
from tests.test_main import (
    P0,
    P1,
    P2,
    _Clock,
    _make_tconfig,
    _write_pipeline_yaml,
    mock_recorder,
)


def _wf(**overrides: Any) -> WorkflowConfig:
    defaults: dict[str, Any] = {
        "id": "w1",
        "name": "nightly",
        "schedule": None,
        "enabled": True,
        "steps": [
            WorkflowStepConfig(0, "pipeline", P1, "orders", True),
            WorkflowStepConfig(1, "transformation", "t1", "marts", True),
        ],
    }
    defaults.update(overrides)
    return WorkflowConfig(**defaults)


def _p_report(cfg: PipelineConfig, status: str = "success") -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id=cfg.id,
        status=status,
        started_at=datetime.now(UTC).isoformat(),
        completed_at=datetime.now(UTC).isoformat(),
        rows_loaded=1,
        error_message="" if status == "success" else "source exploded",
    )


def _t_report(
    cfg: TransformationConfig, status: str = "success"
) -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id=cfg.id,
        status=status,
        started_at=datetime.now(UTC).isoformat(),
        completed_at=datetime.now(UTC).isoformat(),
        error_message="" if status == "success" else "model failed",
    )


# --- due evaluation ---


class TestWorkflowDue:
    @pytest.fixture(autouse=True)
    def _clean(self) -> Iterator[None]:
        main._workflow_started_at.clear()
        yield
        main._workflow_started_at.clear()

    def test_trigger_now_is_manual(self) -> None:
        assert main._workflow_due(_wf(trigger_now=True), datetime.now(UTC)) == (
            "manual"
        )

    def test_trigger_now_outranks_disabled(self) -> None:
        """Disabling stops the schedule, not a run a person asked for."""
        wf = _wf(enabled=False, trigger_now=True, schedule="* * * * *")
        assert main._workflow_due(wf, datetime.now(UTC)) == "manual"

    def test_disabled_is_not_due(self) -> None:
        wf = _wf(enabled=False, schedule="* * * * *")
        assert main._workflow_due(wf, datetime.now(UTC)) is None

    def test_no_schedule_is_manual_only(self) -> None:
        assert main._workflow_due(_wf(schedule=None), datetime.now(UTC)) is None

    def test_never_run_is_due(self) -> None:
        wf = _wf(schedule="0 3 * * *")
        assert main._workflow_due(wf, datetime.now(UTC)) == "schedule"

    def test_before_next_slot_is_not_due(self) -> None:
        now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
        wf = _wf(schedule="0 3 * * *", last_run_at=now - timedelta(hours=1))
        assert main._workflow_due(wf, now) is None

    def test_at_next_slot_is_due(self) -> None:
        now = datetime(2026, 1, 2, 3, 0, tzinfo=UTC)
        wf = _wf(schedule="0 3 * * *", last_run_at=now - timedelta(days=1))
        assert main._workflow_due(wf, now) == "schedule"

    def test_failed_last_run_waits_for_next_slot(self) -> None:
        """last_run_at counts failures too: no retry every tick."""
        now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
        wf = _wf(
            schedule="0 3 * * *",
            last_run_at=now - timedelta(hours=1),
            last_run_status="failed",
        )
        assert main._workflow_due(wf, now) is None

    def test_invalid_cron_is_not_due(self) -> None:
        assert main._workflow_due(_wf(schedule="not cron"), datetime.now(UTC)) is None

    def test_schedule_only_croniter_takes_is_not_due(self) -> None:
        assert main._workflow_due(_wf(schedule="@daily"), datetime.now(UTC)) is None

    def test_local_start_covers_a_lost_start_report(self) -> None:
        """If the start report never landed the server still has the old
        baseline; this process's own start time holds the schedule."""
        now = datetime(2026, 1, 2, 3, 30, tzinfo=UTC)
        wf = _wf(schedule="0 3 * * *", last_run_at=now - timedelta(days=2))
        assert main._workflow_due(wf, now) == "schedule"
        main._workflow_started_at["w1"] = now - timedelta(minutes=29)
        assert main._workflow_due(wf, now) is None


# --- execution ---


def _wf_report() -> WorkflowRunReport:
    return WorkflowRunReport(
        run_id="r",
        workflow_id="w1",
        status="success",
        trigger="schedule",
        started_at="2026-01-01T00:00:00+00:00",
    )


def _keep(report: WorkflowRunReport, attempts: int) -> None:
    main._outbox.put(
        Entry(
            report_outbox.WORKFLOW, report, local=False, central=True, attempts=attempts
        )
    )


class _Recorder:
    """A client whose workflow reports are snapshotted as sent — the worker
    mutates one report object across transitions."""

    def __init__(self, workflows: list[WorkflowConfig]) -> None:
        self.client = MagicMock()
        self.client.get_workflow_configs.return_value = workflows
        self.client.report_pipeline_run.return_value = True
        self.client.report_transformation_run.return_value = True
        self.sent: list[WorkflowRunReport] = []
        self.accept: bool | ReportResult = True
        # When set and true for a report, its answer asks to cancel the run.
        self.cancel_when: Callable[[WorkflowRunReport], bool] | None = None

        def report(r: WorkflowRunReport) -> bool | ReportResult | WorkflowReportAnswer:
            self.sent.append(copy.deepcopy(r))
            if self.cancel_when is not None and self.cancel_when(r):
                return WorkflowReportAnswer(ReportResult.DELIVERED, True)
            return self.accept

        self.client.report_workflow_run.side_effect = report
        # The cancel poller's own client (APIClient.for_thread) is this one.
        self.client.for_thread.return_value = self.client

    def statuses(self) -> list[tuple[str, list[str]]]:
        return [(r.status, [s.status for s in r.step_runs]) for r in self.sent]


class _TickHarness:
    """A files-mode tick with the runs mocked, for the workflow tests."""

    @pytest.fixture(autouse=True)
    def _files_mode(self, tmp_path: Path) -> Iterator[None]:
        self.checkout = tmp_path / "checkout"
        (self.checkout / "pipelines").mkdir(parents=True)
        self.state_dir = tmp_path / "state"
        self.state_dir.mkdir()
        config.PIPELINES_DIR = str(self.checkout)
        config.DLT_STATE_DIR = str(self.state_dir)
        config.AGE_KEY_FILE = ""
        config.PIPELINE_MAX_RETRIES = 0
        main._shutdown = False
        main._recorder = None
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()
        main._workflow_started_at.clear()

        self.p_run = patch("dlt_worker.main.run_pipeline_isolated").start()
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg)
        self.t_run = patch("dlt_worker.main.run_transformation_isolated").start()
        self.t_run.side_effect = lambda cfg, **_: _t_report(cfg)
        patch("dlt_worker.main.trigger_snapshot").start()
        self.sleep = patch("dlt_worker.main.time.sleep").start()
        yield
        patch.stopall()
        config.PIPELINES_DIR = ""
        main._shutdown = False
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()
        main._workflow_started_at.clear()

    def _tick(
        self,
        rec: _Recorder,
        transformations: list[TransformationConfig] | None = None,
        triggers: list[PipelineTrigger] | None = None,
    ) -> main._Tick:
        """One full tick: pipelines → workflows → transformations."""
        rec.client.try_get_pipeline_triggers.return_value = (
            triggers if triggers is not None else [PipelineTrigger(id=P1)]
        )
        rec.client.get_transformation_configs.return_value = (
            transformations if transformations is not None else [_make_tconfig()]
        )
        tick = main._Tick()
        with patch("dlt_worker.main._Tick", return_value=tick):
            main._poll_and_run(rec.client)
        return tick


class TestRunWorkflows(_TickHarness):
    # --- happy path / report sequence ---

    def test_pipeline_step_of_a_file_without_id(self) -> None:
        """A file without id: runs as a step under the uid the poll serves
        for its name; the step finds it by that uid."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", None, schedule=None)
        order: list[str] = []
        self.p_run.side_effect = lambda cfg, **_: (
            order.append(cfg.name) or _p_report(cfg)
        )
        step = WorkflowStepConfig(0, "pipeline", P1, "Orders", True)
        rec = _Recorder([_wf(trigger_now=True, steps=[step])])

        self._tick(rec, triggers=[PipelineTrigger(id=P1, name="orders")])

        assert order == ["orders"]
        assert rec.sent[-1].status == "success"

    def test_happy_path_runs_steps_in_order_and_reports_each_transition(
        self,
    ) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        order: list[str] = []
        self.p_run.side_effect = lambda cfg, **_: order.append(cfg.id) or _p_report(cfg)
        self.t_run.side_effect = lambda cfg, **_: order.append(cfg.id) or _t_report(cfg)
        # Steps arrive sorted by position; the transformation is first here.
        wf = _wf(
            trigger_now=True,
            pending_run_id="11111111-1111-1111-1111-111111111111",
            steps=[
                WorkflowStepConfig(0, "transformation", "t1", "marts", True),
                WorkflowStepConfig(1, "pipeline", P1, "orders", True),
            ],
        )
        rec = _Recorder([wf])

        self._tick(rec)

        assert order == ["t1", P1]
        assert rec.statuses() == [
            ("running", ["pending", "pending"]),  # start: clears trigger_now
            ("running", ["running", "pending"]),
            ("running", ["success", "pending"]),
            ("running", ["success", "running"]),
            ("running", ["success", "success"]),
            ("success", ["success", "success"]),
        ]
        # One identity for the whole run: the pending id, every time.
        assert {r.run_id for r in rec.sent} == {wf.pending_run_id}
        assert {r.trigger for r in rec.sent} == {"manual"}
        assert {r.started_at for r in rec.sent} == {rec.sent[0].started_at}
        final = rec.sent[-1]
        assert final.completed_at
        assert all(s.started_at and s.completed_at for s in final.step_runs)
        # Each step names the run it produced — the id that run was
        # reported under.
        t_report = rec.client.report_transformation_run.call_args[0][0]
        p_report = rec.client.report_pipeline_run.call_args[0][0]
        assert final.step_runs[0].transformation_run_id == t_report.run_id
        assert final.step_runs[1].pipeline_run_id == p_report.run_id
        assert final.step_runs[0].name == "marts"

    def test_running_step_report_names_its_run(self) -> None:
        """A step's "running" report already carries the id of the run it
        is about to make, so a worker killed mid-step leaves the step linked
        to its pipeline/transformation run (the server keeps a stored id
        when a later report leaves it empty)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        order: list[str] = []
        recorder = mock_recorder()
        recorder.record_pipeline_run_start.side_effect = lambda run_id, *_: (
            order.append(f"local {run_id}")
        )
        recorder.record_transformation_run_start.side_effect = lambda run_id, *_: (
            order.append(f"local {run_id}")
        )
        main._recorder = recorder
        rec = _Recorder([_wf(trigger_now=True)])  # p1 then t1
        sent = rec.client.report_workflow_run.side_effect

        def report(r: WorkflowRunReport) -> Any:
            for s in r.step_runs:
                if s.status == "running":
                    order.append(
                        f"running {s.pipeline_run_id or s.transformation_run_id}"
                    )
            return sent(r)

        rec.client.report_workflow_run.side_effect = report
        try:
            self._tick(rec)
        finally:
            main._recorder = None

        final = rec.sent[-1]
        assert final.status == "success"
        running = [
            r.step_runs[i]
            for r in rec.sent
            for i in range(2)
            if r.step_runs[i].status == "running"
        ]
        assert [s.pipeline_run_id for s in running[:1]] == [
            final.step_runs[0].pipeline_run_id
        ]
        assert [s.transformation_run_id for s in running[1:]] == [
            final.step_runs[1].transformation_run_id
        ]
        p_id = final.step_runs[0].pipeline_run_id
        t_id = final.step_runs[1].transformation_run_id
        assert p_id and t_id
        # Local-first: the run's own row exists before a step points at it.
        assert order == [
            f"local {p_id}",
            f"running {p_id}",
            f"local {t_id}",
            f"running {t_id}",
        ]

    def test_scheduled_run_gets_one_generated_uuid(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(schedule="0 3 * * *")])  # never run → due

        self._tick(rec)

        run_ids = {r.run_id for r in rec.sent}
        assert len(run_ids) == 1
        uuid.UUID(run_ids.pop())
        assert {r.trigger for r in rec.sent} == {"schedule"}
        assert rec.sent[-1].status == "success"

    def test_not_due_reports_nothing(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(schedule=None)])

        self._tick(rec)

        assert rec.sent == []
        self.p_run.assert_not_called()

    # --- failure handling ---

    def test_failed_step_skips_the_rest(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        wf = _wf(
            trigger_now=True,
            steps=[
                WorkflowStepConfig(0, "pipeline", P1, "orders", True),
                WorkflowStepConfig(1, "transformation", "t1", "marts", True),
            ],
        )
        rec = _Recorder([wf])

        self._tick(rec)

        self.t_run.assert_not_called()
        final = rec.sent[-1]
        assert final.status == "failed"
        assert [s.status for s in final.step_runs] == ["failed", "skipped"]
        assert final.completed_at
        assert "step 1" in final.error_message
        assert "orders" in final.error_message
        assert "source exploded" in final.error_message
        assert final.step_runs[0].error_message == "source exploded"
        # The failed run is still a run: it has an id and was reported.
        assert final.step_runs[0].pipeline_run_id
        rec.client.report_pipeline_run.assert_called_once()

    def test_disabled_pipeline_file_fails_without_running(self) -> None:
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", P1, schedule=None, enabled=False
        )
        rec = _Recorder([_wf(trigger_now=True)])  # ref_enabled True

        self._tick(rec)

        self.p_run.assert_not_called()
        self.t_run.assert_not_called()
        final = rec.sent[-1]
        assert [s.status for s in final.step_runs] == ["failed", "skipped"]
        assert final.step_runs[0].error_message == (
            "pipeline is disabled (in its definition file)"
        )
        assert final.step_runs[0].pipeline_run_id == ""

    def test_disabled_pipeline_run_by_its_run_now_still_fails_the_step(
        self,
    ) -> None:
        """A Run-now runs a disabled pipeline standalone; a workflow step
        must not take that run as its own — a disabled target fails."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", P1, schedule=None, enabled=False
        )
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec, triggers=[PipelineTrigger(id=P1, trigger_now=True)])

        self.p_run.assert_called_once()  # the Run-now, not the step
        step = rec.sent[-1].step_runs[0]
        assert step.status == "failed"
        assert step.error_message == "pipeline is disabled (in its definition file)"

    def test_pipeline_file_enabled_wins_over_ref_enabled(self) -> None:
        """Worker contract: for a pipeline the definition file's `enabled`
        wins over the database-derived ref_enabled, as for every other
        pipeline field in files mode (the database may lag the checkout)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        wf = _wf(
            trigger_now=True,
            steps=[
                WorkflowStepConfig(0, "pipeline", P1, "orders", False),
                WorkflowStepConfig(1, "transformation", "t1", "marts", True),
            ],
        )
        rec = _Recorder([wf])

        self._tick(rec)

        self.p_run.assert_called_once()
        assert [s.status for s in rec.sent[-1].step_runs] == ["success", "success"]

    def test_disabled_transformation_fails_without_running(self) -> None:
        wf = _wf(
            trigger_now=True,
            steps=[WorkflowStepConfig(0, "transformation", "t1", "marts", False)],
        )
        rec = _Recorder([wf])

        self._tick(rec, transformations=[])

        self.t_run.assert_not_called()
        assert rec.sent[-1].step_runs[0].error_message == "transformation is disabled"

    def test_missing_pipeline_definition_fails_the_step(self) -> None:
        """No file in the checkout (mirror lag, deleted, broken YAML)."""
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        final = rec.sent[-1]
        assert final.status == "failed"
        assert [s.status for s in final.step_runs] == ["failed", "skipped"]
        assert "pipeline not found" in final.step_runs[0].error_message
        self.t_run.assert_not_called()

    def test_missing_transformation_fails_the_step(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec, transformations=[])

        final = rec.sent[-1]
        assert [s.status for s in final.step_runs] == ["success", "failed"]
        assert "transformation not found" in final.step_runs[1].error_message

    def test_pipeline_not_in_poll_response_fails_the_step(self) -> None:
        """No credential file and the poll answered without the pipeline:
        the standalone path skips it; a step fails with that reason."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec, triggers=[])

        self.p_run.assert_not_called()
        msg = rec.sent[-1].step_runs[0].error_message
        assert "poll response does not include it" in msg

    def test_crashing_step_fails_with_type_only(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        self.p_run.side_effect = RuntimeError("password=hunter2")
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        step = rec.sent[-1].step_runs[0]
        assert step.status == "failed"
        assert step.error_message == "internal error (RuntimeError)"
        assert "hunter2" not in rec.sent[-1].error_message

    def test_one_broken_workflow_does_not_stop_the_next(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        bad = _wf(id="w-bad", trigger_now=True)
        good = _wf(id="w-good", trigger_now=True)
        rec = _Recorder([bad, good])

        with patch(
            "dlt_worker.main._workflow_due",
            side_effect=[RuntimeError("boom"), "manual"],
        ):
            self._tick(rec)

        assert {r.workflow_id for r in rec.sent} == {"w-good"}
        assert rec.sent[-1].status == "success"

    def test_shutdown_between_steps_fails_and_skips(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)

        def run_then_shutdown(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            main._shutdown = True
            return _p_report(cfg)

        self.p_run.side_effect = run_then_shutdown
        rec = _Recorder([_wf(trigger_now=True)])
        tick = main._Tick()
        rec.client.try_get_pipeline_triggers.return_value = [PipelineTrigger(id=P1)]
        main._run_due_pipelines(rec.client, tick)
        main._run_due_workflows(rec.client, tick, [_make_tconfig()])

        final = rec.sent[-1]
        assert final.status == "failed"
        assert [s.status for s in final.step_runs] == ["success", "skipped"]
        assert "shut down" in final.error_message

    # --- API compatibility / report failures ---

    def test_api_without_workflows_leaves_the_tick_alone(self) -> None:
        """get_workflow_configs answers [] for an API that predates
        workflows; pipelines and transformations run as before."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        rec = _Recorder([])

        self._tick(rec, transformations=[_make_tconfig(trigger_now=True)])

        self.p_run.assert_called_once()
        self.t_run.assert_called_once()
        rec.client.report_workflow_run.assert_not_called()

    def test_workflow_fetch_crash_is_contained(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        rec = _Recorder([])
        rec.client.get_workflow_configs.side_effect = RuntimeError("boom")

        self._tick(rec, transformations=[_make_tconfig(trigger_now=True)])

        self.t_run.assert_called_once()

    def test_report_failures_do_not_stop_the_workflow(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(trigger_now=True, pending_run_id="pend-1")])
        rec.accept = False

        self._tick(rec)

        self.p_run.assert_called_once()
        self.t_run.assert_called_once()
        assert rec.sent[-1].status == "success"
        # The final outcome waits for the next tick instead of being lost.
        assert main._outbox.workflow_entry("w1") is not None

    def test_undelivered_outcome_is_flushed_and_holds_the_workflow(self) -> None:
        """Until the final report lands the server may still show the run
        pending — re-running it would run one Run-now twice."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        wf = _wf(trigger_now=True, pending_run_id="pend-1")
        rec = _Recorder([wf])
        rec.accept = False
        self._tick(rec)
        assert self.p_run.call_count == 1

        # Next tick: still refused → held back, nothing re-runs.
        rec.sent.clear()
        self._tick(rec)
        assert self.p_run.call_count == 1
        assert [r.status for r in rec.sent] == ["success"]  # the flush only

        # API back: the flush lands and the workflow is no longer held.
        rec.accept = True
        rec.sent.clear()
        rec.client.get_workflow_configs.return_value = [_wf(schedule=None)]
        self._tick(rec)
        assert [r.run_id for r in rec.sent] == ["pend-1"]
        assert len(main._outbox) == 0

    def test_undeliverable_outcome_stops_holding_the_workflow_back(self) -> None:
        """A report the API keeps failing must not stop its workflow for
        good: after _WORKFLOW_REPORT_MAX_ATTEMPTS the workflow runs again,
        and the report is still sent until it lands."""
        report = _wf_report()
        _keep(report, attempts=main._WORKFLOW_REPORT_MAX_ATTEMPTS - 2)
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.TRANSIENT
        wf = _wf()

        main._flush_outbox(client)
        assert main._held_back(wf)

        main._flush_outbox(client)
        assert not main._held_back(wf)
        entry = main._outbox.workflow_entry("w1")
        assert entry is not None
        assert entry.attempts == main._WORKFLOW_REPORT_MAX_ATTEMPTS

        client.report_workflow_run.return_value = ReportResult.DELIVERED
        main._flush_outbox(client)
        assert len(main._outbox) == 0

    def test_rejected_final_report_is_not_retained(self, caplog: Any) -> None:
        """InvalidArgument / NotFound: the same report fails the same way, so
        it is dropped at once — not retried for ten ticks while holding its
        workflow back."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(trigger_now=True, pending_run_id="pend-1")])
        rec.accept = ReportResult.REJECTED

        with caplog.at_level("ERROR", logger="dlt_worker.main"):
            self._tick(rec)

        assert rec.sent[-1].status == "success"
        assert len(main._outbox) == 0
        assert any(
            "pend-1" in r.getMessage() and "not retrying" in r.getMessage()
            for r in caplog.records
        )

        # Next tick: nothing to flush, and the workflow is not held back.
        rec.accept = True
        rec.sent.clear()
        rec.client.get_workflow_configs.return_value = [_wf(trigger_now=True)]
        self._tick(rec)
        assert [r.status for r in rec.sent][-1] == "success"
        assert self.p_run.call_count == 2

    def test_rejected_flush_is_dropped_on_first_refusal(self) -> None:
        _keep(_wf_report(), attempts=1)
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.REJECTED

        main._flush_outbox(client)

        assert len(main._outbox) == 0
        client.report_workflow_run.assert_called_once()

    def test_transient_flush_failure_is_kept(self) -> None:
        report = _wf_report()
        _keep(report, attempts=1)
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.TRANSIENT

        main._flush_outbox(client)

        entry = main._outbox.workflow_entry("w1")
        assert entry is not None
        assert entry.report == report
        assert entry.attempts == 2

    # --- dedupe with standalone runs ---

    def test_pipeline_that_ran_by_its_own_cron_is_not_run_again(self) -> None:
        """Same tick: the pipeline's own schedule fired first; the step
        takes that run instead of loading the same data twice."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)  # */5, never run
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        self.p_run.assert_called_once()
        own_run = rec.client.report_pipeline_run.call_args[0][0]
        final = rec.sent[-1]
        assert final.status == "success"
        assert final.step_runs[0].pipeline_run_id == own_run.run_id

    def test_failed_own_run_fails_the_step_without_rerun(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        self.p_run.assert_called_once()
        final = rec.sent[-1]
        assert [s.status for s in final.step_runs] == ["failed", "skipped"]
        assert "earlier in this tick" in final.step_runs[0].error_message

    def test_transformation_run_by_workflow_is_not_run_again_this_tick(
        self,
    ) -> None:
        """Due by its own schedule AND chained after p1 AND a step: once."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        t1 = _make_tconfig(schedule="* * * * *", trigger_after_pipeline_id=P1)
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec, transformations=[t1])

        self.t_run.assert_called_once()

    def test_step_consumes_the_transformations_pending_trigger(self) -> None:
        """A transformation with a Run-now queued that a workflow runs:
        the step's run IS that run (reported under its pending id)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        t1 = _make_tconfig(trigger_now=True, pending_run_id="t-pend")
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec, transformations=[t1])

        self.t_run.assert_called_once()
        assert rec.sent[-1].step_runs[1].transformation_run_id == "t-pend"

    def test_step_on_a_finished_pending_run_runs_fresh(self) -> None:
        """The transformation's served Run-now id already ran here (its final
        report still in the outbox: the tick's flush missed the API). Its
        report is sent again, which satisfies the Run-now; the step is a run
        of its own on this tick's data, under a fresh id, not the old run's
        outcome. The transformation phase then runs nothing more."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        t1 = _make_tconfig(trigger_now=True, pending_run_id="t-pend")
        kept = _t_report(t1, "failed")
        kept.run_id = "t-pend"
        main._outbox.put(
            Entry(report_outbox.TRANSFORMATION, kept, local=False, central=True)
        )
        rec = _Recorder([_wf(trigger_now=True)])
        # The flush at the tick's start misses, the resend and the step land.
        rec.client.report_transformation_run.side_effect = [False, True, True]

        self._tick(rec, transformations=[t1])

        self.t_run.assert_called_once()
        assert self.t_run.call_args.args[0].pending_run_id == ""
        sent = [c.args[0] for c in rec.client.report_transformation_run.call_args_list]
        assert sent[0] is kept and sent[1] is kept
        fresh = sent[2]
        assert fresh.run_id not in ("", "t-pend") and fresh.status == "success"
        assert len(main._outbox) == 0
        final = rec.sent[-1]
        assert final.status == "success"
        assert final.step_runs[1].transformation_run_id == fresh.run_id

    def test_step_whose_run_finished_in_between_runs_fresh(self) -> None:
        """The start write finds the transformation's row finished after the
        check found it not (another writer in between): the step does not
        take that outcome; it runs under a fresh id."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        recorder = mock_recorder()
        recorder.record_transformation_run_start.side_effect = [
            workspace_db.StartResult.FINISHED,
            workspace_db.StartResult.RECORDED,
        ]
        main._recorder = recorder
        try:
            rec = _Recorder([_wf(trigger_now=True)])
            self._tick(
                rec,
                transformations=[
                    _make_tconfig(trigger_now=True, pending_run_id="t-pend")
                ],
            )
        finally:
            main._recorder = None

        self.t_run.assert_called_once()
        assert self.t_run.call_args.args[0].pending_run_id == ""
        starts = recorder.record_transformation_run_start.call_args_list
        assert starts[0].args[0] == "t-pend" and starts[1].args[0] != "t-pend"
        final = rec.sent[-1]
        assert final.status == "success"
        assert final.step_runs[1].transformation_run_id == starts[1].args[0]

    def test_workflow_pipeline_success_chains_its_transformations(self) -> None:
        """trigger_after_pipeline still fires for a pipeline a workflow ran
        (when the chained transformation is not itself a step)."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        chained = _make_tconfig(id="t9", trigger_after_pipeline_id=P1)
        wf = _wf(
            trigger_now=True,
            steps=[WorkflowStepConfig(0, "pipeline", P1, "orders", True)],
        )
        rec = _Recorder([wf])

        tick = self._tick(rec, transformations=[chained])

        assert tick.succeeded == {P1}
        self.t_run.assert_called_once()
        assert self.t_run.call_args[0][0].id == "t9"

    def _recreate_orders_mid_run(self) -> None:
        """``orders`` (P1, dlt_name pipeline_1) runs; while it does, it is
        deleted and a new ``orders`` (P2, pipeline_2) is created, and the
        checkout already has the new file. The transformation and workflow
        configs, fetched after the pipelines phase, name the new one."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", P1, schedule=None, dlt_name="pipeline_1"
        )

        def run(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(
                self.checkout, "orders.yaml", P2, schedule=None, dlt_name="pipeline_2"
            )
            return _p_report(cfg)

        self.p_run.side_effect = run

    def _orders_trigger(self) -> list[PipelineTrigger]:
        return [
            PipelineTrigger(
                id=P1, name="orders", trigger_now=True, pending_run_id="r-old"
            )
        ]

    def test_recreated_name_mid_run_chains_nothing_after_the_new_one(self) -> None:
        """The old pipeline's success chains only what runs after its uid,
        never what runs after the new pipeline under the same name."""
        self._recreate_orders_mid_run()
        after_new = _make_tconfig(id="t-new", trigger_after_pipeline_id=P2)
        rec = _Recorder([])

        tick = self._tick(
            rec, transformations=[after_new], triggers=self._orders_trigger()
        )

        assert self.p_run.call_count == 1
        assert tick.succeeded == {P1}
        self.t_run.assert_not_called()
        # Reported as the pipeline that ran: its uid and its dlt_name.
        final = rec.client.report_pipeline_run.call_args[0][0]
        assert (final.pipeline_id, final.dlt_name) == (P1, "pipeline_1")

    def test_recreated_name_mid_run_file_without_id(self) -> None:
        """Same race with files that carry no id: (release B): the run went
        under the uid the poll served when the tick started, and only that
        uid succeeded."""
        _write_pipeline_yaml(
            self.checkout, "orders.yaml", None, schedule=None, dlt_name="pipeline_1"
        )

        def run(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(
                self.checkout, "orders.yaml", None, schedule=None, dlt_name="pipeline_2"
            )
            return _p_report(cfg)

        self.p_run.side_effect = run
        after_new = _make_tconfig(id="t-new", trigger_after_pipeline_id=P2)
        step = WorkflowStepConfig(0, "pipeline", P2, "orders", True)
        rec = _Recorder([_wf(trigger_now=True, steps=[step])])

        tick = self._tick(
            rec, transformations=[after_new], triggers=self._orders_trigger()
        )

        assert self.p_run.call_count == 1
        assert tick.succeeded == {P1}
        self.t_run.assert_not_called()
        assert rec.sent[-1].status == "failed"
        final = rec.client.report_pipeline_run.call_args[0][0]
        assert (final.pipeline_id, final.dlt_name) == (P1, "pipeline_1")

    def test_recreated_name_mid_run_is_not_the_new_ones_step(self) -> None:
        """A step of the new pipeline neither reuses the old one's run nor
        runs the old one's file: this tick's checkout has no file for the
        new uid yet, so the step fails as not found."""
        self._recreate_orders_mid_run()
        step = WorkflowStepConfig(0, "pipeline", P2, "orders", True)
        rec = _Recorder([_wf(trigger_now=True, steps=[step])])

        self._tick(rec, transformations=[], triggers=self._orders_trigger())

        assert self.p_run.call_count == 1  # the old one's own Run-now only
        final = rec.sent[-1]
        assert final.status == "failed"
        assert final.step_runs[0].pipeline_run_id != "r-old"
        assert "pipeline not found" in final.step_runs[0].error_message

    def test_step_reuses_the_run_of_its_own_uid(self) -> None:
        """The same pipeline's run this tick is the step's outcome, found by
        the uid and not the name."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        step = WorkflowStepConfig(0, "pipeline", P1, "orders", True)
        rec = _Recorder([_wf(trigger_now=True, steps=[step])])

        self._tick(rec, transformations=[], triggers=self._orders_trigger())

        assert self.p_run.call_count == 1
        assert rec.sent[-1].status == "success"
        assert rec.sent[-1].step_runs[0].pipeline_run_id == "r-old"

    def test_workflow_pipeline_success_moves_its_own_cron_baseline(self) -> None:
        """A workflow-run pipeline records last_run_at in scheduler.json,
        so its own schedule does not re-fire right after."""
        now = datetime.now(UTC)
        hourly = f"{(now.minute + 30) % 60} * * * *"
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=hourly)
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/orders", now - timedelta(hours=2))  # due by its own cron
        state = SchedulerState.load(str(self.state_dir))

        # Workflow first (its own cron is evaluated in the pipelines phase,
        # which already ran it this tick in the full flow — so run the
        # workflow phase directly against a tick whose phase was skipped).
        rec = _Recorder([_wf(trigger_now=True, steps=[_wf().steps[0]])])
        tick = main._Tick(
            pipelines={"orders": _load("orders")},
            polled=[PipelineTrigger(id=P1, name="orders")],
            state=state,
        )
        main._creds_cache["orders"] = {}
        main._run_due_workflows(rec.client, tick, [])
        assert self.p_run.call_count == 1

        recorded = SchedulerState.load(str(self.state_dir)).get("dlt/orders")
        assert recorded is not None and recorded >= now

        # Next tick, its own cron is not due any more.
        rec.client.get_workflow_configs.return_value = []
        self._tick(rec, transformations=[])
        assert self.p_run.call_count == 1

    def test_workflow_step_failure_backs_off_its_own_cron(self) -> None:
        """Failure bookkeeping is shared too: a pipeline that just failed
        as a step waits for its next own slot instead of firing next tick."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule="0 0 * * *")
        state = SchedulerState.load(str(self.state_dir))
        state.record("dlt/orders", datetime.now(UTC) - timedelta(days=2))
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder([_wf(trigger_now=True, steps=[_wf().steps[0]])])
        tick = main._Tick(
            pipelines={"orders": _load("orders")},
            polled=[PipelineTrigger(id=P1, name="orders")],
            state=SchedulerState.load(str(self.state_dir)),
        )
        main._creds_cache["orders"] = {}
        main._run_due_workflows(rec.client, tick, [])
        assert "pipeline/dlt/orders" in main._last_failure_at

        rec.client.get_workflow_configs.return_value = []
        self._tick(rec, transformations=[])
        assert self.p_run.call_count == 1

    def test_step_runs_carry_workflow_trigger_in_telemetry(self) -> None:
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)
        rec = _Recorder([_wf(trigger_now=True)])

        with patch("dlt_worker.main.telemetry.record_pipeline_run") as rec_metric:
            self._tick(rec)

        assert rec_metric.call_args[0][3] == "workflow"


# --- cancel, retries and continue-on-failure (Workflow Phase 2) ---

_real_sleep = time.sleep


def _step(
    position: int, kind: str, ref: str, name: str, **policy: Any
) -> WorkflowStepConfig:
    return WorkflowStepConfig(position, kind, ref, name, True, **policy)


def _cancelled_p_report(cfg: PipelineConfig) -> PipelineRunReport:
    report = _p_report(cfg, "failed")
    report.status = "cancelled"
    report.error_message = run_isolation.CANCELLED_MESSAGE
    return report


class TestCancel(_TickHarness):
    """A cancel asked for in any report's answer stops the run: before the
    next step, or by stopping the step's run (run_isolation kills it)."""

    @pytest.fixture(autouse=True)
    def _poll(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "WORKFLOW_CANCEL_POLL_SECONDS", 1)
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)

    def test_a_run_cancelled_as_it_starts_runs_no_step(self) -> None:
        """A pending run cancelled while the worker picked it up: the first
        "running" report already answers cancel."""
        rec = _Recorder([_wf(trigger_now=True, pending_run_id="r-1")])
        rec.cancel_when = lambda r: True

        self._tick(rec)

        self.p_run.assert_not_called()
        self.t_run.assert_not_called()
        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert final.error_message == "cancelled before step 1 (pipeline 'orders') ran"
        assert [s.status for s in final.step_runs] == ["skipped", "skipped"]
        assert [s.attempt for s in final.step_runs] == [0, 0]
        assert final.completed_at
        assert rec.statuses() == [
            ("running", ["pending", "pending"]),
            ("cancelled", ["skipped", "skipped"]),
        ]

    def test_a_failure_that_beats_the_cancel_ends_cancelled(self) -> None:
        """The run fails after the cancel was set (an in-process run, or a
        report that reached the supervisor first): stopped, not failed — for
        the pipeline run, the step and the workflow run alike."""
        asked = threading.Event()
        rec = _Recorder([_wf(trigger_now=True)])
        rec.cancel_when = lambda r: asked.is_set()

        def run(cfg: PipelineConfig, cancel: threading.Event | None = None) -> Any:
            assert cancel is not None
            asked.set()
            assert cancel.wait(10), "the cancel never reached the run"
            return _p_report(cfg, "failed")

        self.p_run.side_effect = run

        self._tick(rec)

        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert final.error_message == "cancelled while step 1 (pipeline 'orders') ran"
        assert [s.status for s in final.step_runs] == ["cancelled", "skipped"]
        p_report = rec.client.report_pipeline_run.call_args[0][0]
        assert p_report.status == "cancelled"
        assert "source exploded" in p_report.error_message
        assert main._last_failure_at == {}

    def test_a_step_failing_once_cancelled_ends_cancelled(self) -> None:
        """Whatever made the step fail, a cancel already set ends it
        cancelled, and the run with it — a person asked for it to stop."""
        rec = _Recorder([_wf(trigger_now=True)])

        def step(
            step: WorkflowStepConfig,
            step_run: WorkflowStepRunReport,
            *args: Any,
            **_: Any,
        ) -> Any:
            args[-1].set()  # the cancel event, as the poller sets it
            step_run.status = "failed"
            step_run.error_message = "pipeline cannot run: no credentials"
            step_run.completed_at = "2026-01-01T00:00:00+00:00"
            return main._StepRun.EXECUTED

        with patch("dlt_worker.main._run_workflow_step", side_effect=step):
            self._tick(rec)

        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert [s.status for s in final.step_runs] == ["cancelled", "skipped"]
        assert final.step_runs[0].error_message == (
            "cancelled (it failed as it was cancelled:"
            " pipeline cannot run: no credentials)"
        )

    def _cancelled_t_step(self, rec: _Recorder) -> list[threading.Event | None]:
        """t1 as the workflow's one step, cancelled while it runs; returns the
        cancel events of every transformation run, the step's first."""
        rec.cancel_when = lambda r: r.step_runs[0].status == "running"
        runs: list[threading.Event | None] = []

        def t_run(
            cfg: TransformationConfig, cancel: threading.Event | None = None
        ) -> Any:
            runs.append(cancel)
            if cancel is not None and cancel.wait(10):
                report = _t_report(cfg, "failed")
                report.status = "cancelled"
                return report
            return _t_report(cfg)

        self.t_run.side_effect = t_run
        return runs

    @staticmethod
    def _t_wf() -> WorkflowConfig:
        return _wf(
            trigger_now=True,
            steps=[WorkflowStepConfig(0, "transformation", "t1", "marts", True)],
        )

    def test_a_cron_due_target_runs_afresh_after_a_cancelled_step(self) -> None:
        """A transformation a workflow's cancel stopped is not that
        transformation's own run of the tick: its due run still goes."""
        rec = _Recorder([self._t_wf()])
        runs = self._cancelled_t_step(rec)

        tick = self._tick(rec, transformations=[_make_tconfig(schedule="* * * * *")])

        assert rec.sent[-1].status == "cancelled"
        assert len(runs) == 2
        assert tick.transformation_runs["t1"].status == "success"
        sent = [c[0][0] for c in rec.client.report_transformation_run.call_args_list]
        assert [r.status for r in sent] == ["cancelled", "success"]
        assert sent[0].run_id != sent[1].run_id

    def test_a_run_now_spent_by_a_failed_attempt_is_not_reported_again(self) -> None:
        """Attempt 1 ran the Run-now's id and failed, the retry (a fresh id)
        was cancelled: the Run-now keeps attempt 1's report, alone."""
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[_step(0, "transformation", "t1", "marts", retries=1)],
                )
            ]
        )
        rec.cancel_when = lambda r: (
            r.step_runs[0].attempt == 2 and (r.step_runs[0].status == "running")
        )
        runs: list[str] = []

        def t_run(
            cfg: TransformationConfig, cancel: threading.Event | None = None
        ) -> Any:
            runs.append(cfg.pending_run_id)
            if len(runs) == 1:
                return _t_report(cfg, "failed")
            assert cancel is not None and cancel.wait(10)
            report = _t_report(cfg, "failed")
            report.status = "cancelled"
            return report

        self.t_run.side_effect = t_run
        pending = str(uuid.uuid4())

        self._tick(
            rec,
            transformations=[_make_tconfig(trigger_now=True, pending_run_id=pending)],
        )

        assert runs == [pending, ""]
        sent = [c[0][0] for c in rec.client.report_transformation_run.call_args_list]
        assert [(r.run_id == pending, r.status) for r in sent] == [
            (True, "failed"),
            (False, "cancelled"),
        ]
        assert rec.sent[-1].status == "cancelled"

    def test_a_run_now_the_cancelled_step_took_is_spent(self) -> None:
        """The step ran the queued Run-now under its id and the cancel ended
        it: the transformation phase neither runs nor re-reports that id."""
        rec = _Recorder([self._t_wf()])
        runs = self._cancelled_t_step(rec)
        pending = str(uuid.uuid4())

        tick = self._tick(
            rec,
            transformations=[_make_tconfig(trigger_now=True, pending_run_id=pending)],
        )

        assert len(runs) == 1
        sent = [c[0][0] for c in rec.client.report_transformation_run.call_args_list]
        assert [(r.run_id, r.status) for r in sent] == [(pending, "cancelled")]
        assert tick.transformation_runs["t1"].status == "cancelled"

    def test_cancel_between_steps(self) -> None:
        rec = _Recorder([_wf(trigger_now=True)])
        rec.cancel_when = lambda r: r.step_runs[0].status == "success"

        self._tick(rec)

        self.p_run.assert_called_once()
        self.t_run.assert_not_called()
        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert final.error_message == (
            "cancelled before step 2 (transformation 'marts') ran"
        )
        assert [s.status for s in final.step_runs] == ["success", "skipped"]

    def test_cancel_mid_step_stops_the_steps_run(self) -> None:
        """The background re-send learns of the cancel while the pipeline
        runs; the event handed to its run is set, the run ends cancelled and
        is not retried, and nothing about it counts as a failure."""
        config.PIPELINE_MAX_RETRIES = 2
        asked = threading.Event()
        rec = _Recorder([_wf(trigger_now=True)])
        rec.cancel_when = lambda r: asked.is_set()

        def run(cfg: PipelineConfig, cancel: threading.Event | None = None) -> Any:
            assert cancel is not None
            asked.set()  # a person pressed Cancel
            assert cancel.wait(10), "the cancel never reached the run"
            return _cancelled_p_report(cfg)

        self.p_run.side_effect = run

        tick = self._tick(rec)

        self.p_run.assert_called_once()
        self.t_run.assert_not_called()
        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert final.error_message == "cancelled while step 1 (pipeline 'orders') ran"
        assert [s.status for s in final.step_runs] == ["cancelled", "skipped"]
        step = final.step_runs[0]
        assert step.completed_at
        assert step.error_message == run_isolation.CANCELLED_MESSAGE
        assert step.attempt == 1
        # The pipeline run itself is recorded and reported cancelled ...
        p_report = rec.client.report_pipeline_run.call_args[0][0]
        assert (p_report.status, p_report.run_id) == ("cancelled", step.pipeline_run_id)
        assert tick.pipeline_runs[P1].status == "cancelled"
        # ... and is no failure: no backoff, no baseline, no chain.
        assert main._last_failure_at == {}
        assert P1 not in tick.succeeded
        # What the background thread sent again is the run as it was: the
        # step running, linked to its run.
        resent = [
            r for r in rec.sent if r.status == "running" and r.step_runs[0].status
        ]
        assert any(
            r.step_runs[0].status == "running"
            and r.step_runs[0].pipeline_run_id == step.pipeline_run_id
            for r in resent
        )

    def test_mid_step_checks_can_be_turned_off(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(config, "WORKFLOW_CANCEL_POLL_SECONDS", 0)
        rec = _Recorder([_wf(trigger_now=True)])

        with patch("dlt_worker.main.threading.Thread") as thread:
            self._tick(rec)

        thread.assert_not_called()
        assert rec.sent[-1].status == "success"
        # start, step 1 running, its end, step 2 running, its end, final
        assert len(rec.sent) == 6

    def test_the_last_step_ends_the_run_as_it_ended(self) -> None:
        """A cancel learnt from the last step's end report has nothing left
        to stop: the run's outcome stands."""
        rec = _Recorder([_wf(trigger_now=True)])
        rec.cancel_when = lambda r: r.step_runs[1].status == "success"

        self._tick(rec)

        assert rec.sent[-1].status == "success"

    def test_a_cancel_during_a_retry_wait_cancels_the_step(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        waited = threading.Event()
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[
                        _step(0, "pipeline", P1, "orders", retries=2,
                              retry_delay_seconds=100),
                        _step(1, "transformation", "t1", "marts"),
                    ],
                )
            ]
        )  # fmt: skip
        rec.cancel_when = lambda r: waited.is_set()

        def sleep(seconds: float) -> None:
            waited.set()
            _real_sleep(0.05)

        with patch("dlt_worker.main.time.sleep", side_effect=sleep):
            self._tick(rec)

        self.p_run.assert_called_once()
        final = rec.sent[-1]
        assert final.status == "cancelled"
        assert final.error_message == "cancelled while step 1 (pipeline 'orders') ran"
        step = final.step_runs[0]
        assert (step.status, step.attempt) == ("cancelled", 1)
        assert step.error_message == (
            "cancelled while waiting to retry (attempt 1 failed: source exploded)"
        )
        assert final.step_runs[1].status == "skipped"

    def test_a_cancelled_run_is_not_taken_by_another_step(self) -> None:
        prior = main._RunOutcome(run_id="r", status="cancelled")
        assert main._reusable(prior, fresh=False) is None
        failed = main._RunOutcome(run_id="r", status="failed")
        assert main._reusable(failed, fresh=False) is failed
        assert main._reusable(failed, fresh=True) is None


class TestStepRetries(_TickHarness):
    @pytest.fixture(autouse=True)
    def _pipeline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "WORKFLOW_CANCEL_POLL_SECONDS", 0)
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)

    def _wf_with(self, **policy: Any) -> WorkflowConfig:
        return _wf(
            trigger_now=True,
            steps=[
                _step(0, "pipeline", P1, "orders", **policy),
                _step(1, "transformation", "t1", "marts"),
            ],
        )

    def test_a_failed_attempt_is_run_again_after_a_doubling_delay(self) -> None:
        outcomes = iter(["failed", "failed", "success"])
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, next(outcomes))
        rec = _Recorder([self._wf_with(retries=2, retry_delay_seconds=10)])

        self._tick(rec)

        assert self.p_run.call_count == 3
        # 10 s before attempt 2, 20 s before attempt 3, a second at a time.
        assert self.sleep.call_count == 30
        final = rec.sent[-1]
        assert final.status == "success"
        step = final.step_runs[0]
        assert (step.status, step.attempt) == ("success", 3)
        runs = [c[0][0] for c in rec.client.report_pipeline_run.call_args_list]
        assert [r.status for r in runs] == ["failed", "failed", "success"]
        assert len({r.run_id for r in runs}) == 3  # each attempt its own run
        assert step.pipeline_run_id == runs[-1].run_id
        # Each attempt is reported running with its own run and number; the
        # step's start stays the first attempt's.
        running = [
            (r.step_runs[0].attempt, r.step_runs[0].pipeline_run_id)
            for r in rec.sent
            if r.step_runs[0].status == "running"
        ]
        assert running == [(n + 1, runs[n].run_id) for n in range(3)]
        assert {r.step_runs[0].started_at for r in rec.sent[1:]} == {step.started_at}

    def test_retries_exhausted_fail_the_step(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder([self._wf_with(retries=1)])

        self._tick(rec)

        assert self.p_run.call_count == 2
        self.sleep.assert_not_called()
        final = rec.sent[-1]
        assert final.status == "failed"
        assert [s.status for s in final.step_runs] == ["failed", "skipped"]
        assert final.step_runs[0].attempt == 2
        # Every report carries each step's allowance from the served config.
        assert {
            (r.step_runs[0].max_attempts, r.step_runs[1].max_attempts) for r in rec.sent
        } == {(2, 1)}
        assert final.step_runs[0].error_message == "source exploded"
        self.t_run.assert_not_called()

    def test_a_step_that_ran_nothing_is_not_retried(self) -> None:
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[
                        WorkflowStepConfig(
                            0, "transformation", "t1", "marts", False, retries=3
                        )
                    ],
                )
            ]
        )

        self._tick(rec)

        self.t_run.assert_not_called()
        step = rec.sent[-1].step_runs[0]
        assert (step.status, step.attempt) == ("failed", 1)
        assert step.error_message == "transformation is disabled"

    def test_a_reused_failure_is_attempt_one_and_the_retry_runs_afresh(
        self,
    ) -> None:
        """The pipeline's own cron ran and failed this tick: the step takes
        that run as attempt 1, its retry runs the pipeline again."""
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1)  # its own cron
        outcomes = iter(["failed", "success"])
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, next(outcomes))
        rec = _Recorder([self._wf_with(retries=1)])

        self._tick(rec)

        assert self.p_run.call_count == 2
        own, retry = [c[0][0] for c in rec.client.report_pipeline_run.call_args_list]
        step = rec.sent[-1].step_runs[0]
        assert (step.status, step.attempt) == ("success", 2)
        assert step.pipeline_run_id == retry.run_id != own.run_id

    def test_a_transformation_retry_runs_under_a_fresh_id(self) -> None:
        """Attempt 1 is the queued Run-now's run; a retry is a run of its own."""
        outcomes = iter(["failed", "success"])
        self.t_run.side_effect = lambda cfg, **_: _t_report(cfg, next(outcomes))
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[_step(0, "transformation", "t1", "marts", retries=1)],
                )
            ]
        )

        self._tick(
            rec, transformations=[_make_tconfig(trigger_now=True, pending_run_id="tp")]
        )

        ids = [
            c[0][0].run_id for c in rec.client.report_transformation_run.call_args_list
        ]
        assert ids[0] == "tp"
        assert len(ids) == 2 and ids[1] != "tp"
        step = rec.sent[-1].step_runs[0]
        assert (step.status, step.attempt, step.transformation_run_id) == (
            "success",
            2,
            ids[1],
        )

    def test_shutdown_during_the_wait_leaves_the_step_failed(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder([self._wf_with(retries=3, retry_delay_seconds=5)])

        def sleep(seconds: float) -> None:
            main._shutdown = True

        with patch("dlt_worker.main.time.sleep", side_effect=sleep):
            self._tick(rec)

        self.p_run.assert_called_once()
        final = rec.sent[-1]
        assert final.status == "failed"
        assert (final.step_runs[0].status, final.step_runs[0].attempt) == (
            "failed",
            1,
        )

    def test_every_report_carries_the_attempt(self) -> None:
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        for r in rec.sent:
            for s in r.step_runs:
                assert s.attempt == (0 if s.status in ("pending", "skipped") else 1)


class TestContinueOnFailure(_TickHarness):
    @pytest.fixture(autouse=True)
    def _pipeline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "WORKFLOW_CANCEL_POLL_SECONDS", 0)
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)

    def test_later_steps_run_and_the_run_fails(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[
                        _step(0, "pipeline", P1, "orders", on_failure="continue"),
                        _step(1, "transformation", "t1", "marts"),
                    ],
                )
            ]
        )

        self._tick(rec)

        self.t_run.assert_called_once()
        final = rec.sent[-1]
        assert final.status == "failed"
        assert [s.status for s in final.step_runs] == ["failed", "success"]
        assert final.error_message == (
            "step 1 (pipeline 'orders') failed: source exploded"
        )
        # The failed step's end is reported before the next step starts.
        assert ("running", ["failed", "pending"]) in rec.statuses()

    def test_the_message_counts_the_other_failures(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        self.t_run.side_effect = lambda cfg, **_: _t_report(cfg, "failed")
        rec = _Recorder(
            [
                _wf(
                    trigger_now=True,
                    steps=[
                        _step(0, "pipeline", P1, "orders", on_failure="continue"),
                        _step(1, "transformation", "t1", "marts",
                              on_failure="continue"),
                    ],
                )
            ]
        )  # fmt: skip

        self._tick(rec)

        final = rec.sent[-1]
        assert [s.status for s in final.step_runs] == ["failed", "failed"]
        assert final.error_message == (
            "step 1 (pipeline 'orders') failed: source exploded"
            " (and 1 more step(s) failed after it)"
        )

    def test_stop_is_still_the_default(self) -> None:
        self.p_run.side_effect = lambda cfg, **_: _p_report(cfg, "failed")
        rec = _Recorder([_wf(trigger_now=True)])

        self._tick(rec)

        self.t_run.assert_not_called()
        assert [s.status for s in rec.sent[-1].step_runs] == ["failed", "skipped"]


class TestPipelineRetryAndCancel:
    """_run_with_retry: the pipeline's own retries never retry a run a
    cancel stopped, and a failure once the cancel is set ends cancelled."""

    @pytest.fixture(autouse=True)
    def _setup(self) -> Iterator[None]:
        config.PIPELINE_MAX_RETRIES = 2
        config.PIPELINE_RETRY_BASE_DELAY = 30
        main._shutdown = False
        main._recorder = None
        self.client = MagicMock()
        self.client.report_pipeline_run.return_value = True
        self.client.try_get_pipeline_triggers.return_value = None
        patch("dlt_worker.main.time.sleep").start()
        patch("dlt_worker.main._refresh_config").start()
        yield
        patch.stopall()
        config.PIPELINE_MAX_RETRIES = 0

    def _cfg(self) -> PipelineConfig:
        return PipelineConfig(
            id=P1,
            name="orders",
            source_type="rest_api",
            source_config={},
            source_credentials={},
            dataset_name="orders",
            schedule=None,
            write_disposition="append",
            enabled=True,
        )

    def test_a_cancelled_run_is_never_retried(self) -> None:
        cfg = self._cfg()
        with patch(
            "dlt_worker.main.run_pipeline_isolated",
            side_effect=lambda c, **_: _cancelled_p_report(c),
        ) as run:
            report = main._run_with_retry(cfg, "run-1", self.client)
        run.assert_called_once()
        assert report is not None and report.status == "cancelled"
        sent = self.client.report_pipeline_run.call_args[0][0]
        assert (sent.run_id, sent.status) == ("run-1", "cancelled")

    def test_a_last_attempt_failing_once_cancelled_ends_cancelled(self) -> None:
        config.PIPELINE_MAX_RETRIES = 0
        cancel = threading.Event()
        cancel.set()
        with patch(
            "dlt_worker.main.run_pipeline_isolated",
            side_effect=lambda c, **_: _p_report(c, "failed"),
        ):
            report = main._run_with_retry(
                cfg := self._cfg(), "run-1", self.client, cancel=cancel
            )
        assert cfg.id == P1
        assert report is not None and report.status == "cancelled"
        sent = self.client.report_pipeline_run.call_args[0][0]
        assert sent.status == "cancelled"

    def test_a_transformation_failing_once_cancelled_ends_cancelled(self) -> None:
        main._last_failure_at.clear()
        cancel = threading.Event()
        cancel.set()
        with patch(
            "dlt_worker.main.run_transformation_isolated",
            side_effect=lambda c, **_: _t_report(c, "failed"),
        ):
            report = main._execute_transformation(
                _make_tconfig(),
                datetime.now(UTC),
                self.client,
                "workflow",
                cancel=cancel,
            )
        assert report is not None and report.status == "cancelled"
        assert report.error_message.startswith(run_isolation.CANCELLED_MESSAGE)
        assert main._last_failure_at == {}

    def test_a_cancel_during_the_backoff_ends_the_run_cancelled(self) -> None:
        cfg = self._cfg()
        cancel = threading.Event()
        with (
            patch(
                "dlt_worker.main.run_pipeline_isolated",
                side_effect=lambda c, **_: _p_report(c, "failed"),
            ) as run,
            patch("dlt_worker.main.time.sleep", side_effect=lambda _: cancel.set()),
        ):
            report = main._run_with_retry(cfg, "run-1", self.client, cancel=cancel)
        run.assert_called_once()
        assert report is not None
        assert report.status == "cancelled"
        assert report.error_message == (
            "cancelled: its workflow run was cancelled"
            " (after attempt 1 failed: source exploded)"
        )

    def test_a_cancelled_run_backs_nothing_off(self) -> None:
        cfg = self._cfg()
        main._last_failure_at.clear()
        with patch(
            "dlt_worker.main.run_pipeline_isolated",
            side_effect=lambda c, **_: _cancelled_p_report(c),
        ):
            run = main._execute_pipeline(cfg, datetime.now(UTC), self.client)
        assert run.report is not None and run.report.status == "cancelled"
        assert main._last_failure_at == {}

    def test_a_cancelled_transformation_backs_nothing_off(self) -> None:
        main._last_failure_at.clear()
        t = _make_tconfig()

        def cancelled(cfg: TransformationConfig, **_: Any) -> TransformationRunReport:
            report = _t_report(cfg, "failed")
            report.status = "cancelled"
            return report

        with patch(
            "dlt_worker.main.run_transformation_isolated", side_effect=cancelled
        ):
            report = main._execute_transformation(
                t, datetime.now(UTC), self.client, "workflow"
            )
        assert report is not None and report.status == "cancelled"
        assert main._last_failure_at == {}


def test_a_report_answer_without_cancel_word_is_no_cancel() -> None:
    """A bare ReportResult (or bool), as an older client stub answers."""
    client = MagicMock()
    report = _wf_report()
    for answer, delivered in ((True, True), (ReportResult.REJECTED, False)):
        client.report_workflow_run.return_value = answer
        got = main._send_workflow_report(client, report)
        assert bool(got) is delivered
        assert got.cancel_requested is False
    client.report_workflow_run.return_value = WorkflowReportAnswer(
        ReportResult.DELIVERED, True
    )
    assert main._send_workflow_report(client, report).cancel_requested is True


def test_the_orphan_claim_reports_a_cancelled_run_cancelled() -> None:
    """At startup, the orphan the database reads as cancelled goes out as
    such, through the same path as a failed one."""
    recorder = mock_recorder()
    cancelled = WorkflowRunReport(
        run_id="r-1",
        workflow_id="w1",
        status="cancelled",
        trigger="manual",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:05:00+00:00",
        error_message="cancelled between steps (the worker restarted)",
        step_runs=[WorkflowStepRunReport(0, "pipeline", P1, "orders", "skipped")],
    )
    recorder.orphaned_workflow_runs.return_value = [cancelled]
    client = MagicMock()
    client.report_workflow_run.return_value = WorkflowReportAnswer(
        ReportResult.DELIVERED, True
    )
    with patch.object(main, "_recorder", recorder):
        main._finalize_orphans(client)
    sent = client.report_workflow_run.call_args[0][0]
    assert (sent.run_id, sent.status) == ("r-1", "cancelled")
    assert main._outbox.get(report_outbox.WORKFLOW, "r-1") is None


def _load(name: str) -> PipelineConfig:
    cfg = main._reload_definition(name)
    assert cfg is not None
    return cfg


# --- time: run starts vs. the tick's schedule baseline ---


class TestWorkflowTimes:
    """A workflow runs after every due pipeline of the tick, so its steps
    start long after the tick did. Each run records when it actually began
    (durations, the stuck-run sweep), while a pipeline's own cron baseline
    stays the tick time whichever way it was run — a standalone run and a
    workflow step move it alike, so the schedule does not drift."""

    TICK = datetime(2026, 1, 1, 10, 0, 5, tzinfo=UTC)

    @pytest.fixture(autouse=True)
    def _files_mode(self, tmp_path: Path) -> Iterator[None]:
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
        main._workflow_started_at.clear()
        self.recorder = mock_recorder()
        main._recorder = self.recorder
        self.clock = _Clock(self.TICK)

        # p0: hourly, due this tick, takes 20 minutes. p1: every 15 minutes,
        # last run a moment before the tick, so only the workflow runs it.
        _write_pipeline_yaml(self.checkout, "a_long.yaml", P0, schedule="0 * * * *")
        _write_pipeline_yaml(self.checkout, "b_step.yaml", P1, schedule="*/15 * * * *")
        state = SchedulerState.load(str(self.state_dir))
        state.record(P0, datetime(2026, 1, 1, 9, 0, 5, tzinfo=UTC))
        state.record(P1, datetime(2026, 1, 1, 10, 0, 1, tzinfo=UTC))

        durations = {P0: 20, P1: 5}
        self.p_status = "success"

        def run_pipeline(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            report = self.clock.run_for(cfg, durations[cfg.id])
            if cfg.id == P1:
                report.status = self.p_status
            return report

        def run_transformation(
            cfg: TransformationConfig, **_: Any
        ) -> TransformationRunReport:
            # The child's own clock, deliberately unlike the run's start.
            report = TransformationRunReport(
                transformation_id=cfg.id,
                status="success",
                started_at="2020-01-01T00:00:00+00:00",
                completed_at="",
            )
            self.clock.at += timedelta(minutes=10)
            report.completed_at = self.clock.at.isoformat()
            return report

        patch("dlt_worker.main._utcnow", self.clock).start()
        patch("dlt_worker.main.run_pipeline_isolated", side_effect=run_pipeline).start()
        patch(
            "dlt_worker.main.run_transformation_isolated",
            side_effect=run_transformation,
        ).start()
        patch("dlt_worker.main.trigger_snapshot").start()
        patch("dlt_worker.main.time.sleep").start()
        yield
        patch.stopall()
        main._recorder = None
        config.PIPELINES_DIR = ""
        main._creds_cache.clear()
        main._uid_cache.clear()
        main._last_failure_at.clear()
        main._workflow_started_at.clear()

    def _tick(self, rec: _Recorder) -> None:
        rec.client.try_get_pipeline_triggers.return_value = [
            PipelineTrigger(id=P0),
            PipelineTrigger(id=P1),
        ]
        rec.client.get_transformation_configs.return_value = [_make_tconfig()]
        main._poll_and_run(rec.client)

    def _workflow(self) -> WorkflowConfig:
        return _wf(
            trigger_now=True,
            steps=[
                WorkflowStepConfig(0, "pipeline", P1, "b_step", True),
                WorkflowStepConfig(1, "transformation", "t1", "nightly", True),
            ],
        )

    def _at(self, minutes: int) -> datetime:
        return self.TICK + timedelta(minutes=minutes)

    def test_step_keeps_the_pipelines_cron_baseline_on_the_tick(self) -> None:
        rec = _Recorder([self._workflow()])

        self._tick(rec)

        state = SchedulerState.load(str(self.state_dir))
        assert state.get("dlt/a_long") == self.TICK
        # Not 10:20:05, when the step got its turn: that would move a
        # */15 schedule's next slot from 10:15 to 10:30.
        assert state.get("dlt/b_step") == self.TICK

    def test_failed_step_backs_off_from_the_tick(self) -> None:
        self.p_status = "failed"
        rec = _Recorder([self._workflow()])

        self._tick(rec)

        assert rec.sent[-1].status == "failed"
        assert main._last_failure_at["pipeline/dlt/b_step"] == self.TICK

    def test_step_runs_record_their_own_start(self) -> None:
        rec = _Recorder([self._workflow()])

        self._tick(rec)

        # Pipeline step: local start row, and the run's own report.
        starts = {
            c[0][1]: c[0][2]
            for c in self.recorder.record_pipeline_run_start.call_args_list
        }
        assert starts == {P0: self.TICK, P1: self._at(20)}
        p1_report = next(
            c[0][0]
            for c in rec.client.report_pipeline_run.call_args_list
            if c[0][0].pipeline_id == P1
        )
        assert p1_report.started_at == self._at(20).isoformat()

        # Transformation step: the run's start, not the child's clock.
        [t_start] = self.recorder.record_transformation_run_start.call_args_list
        assert t_start[0][2] == self._at(25)
        t_report = rec.client.report_transformation_run.call_args[0][0]
        assert t_report.started_at == self._at(25).isoformat()

    def test_workflow_and_step_timestamps_follow_the_clock(self) -> None:
        rec = _Recorder([self._workflow()])

        self._tick(rec)

        final = rec.sent[-1]
        assert final.status == "success"
        assert final.started_at == self._at(20).isoformat()
        assert final.completed_at == self._at(35).isoformat()
        assert [(s.started_at, s.completed_at) for s in final.step_runs] == [
            (self._at(20).isoformat(), self._at(25).isoformat()),
            (self._at(25).isoformat(), self._at(35).isoformat()),
        ]
        assert main._workflow_started_at["w1"] == self._at(20)


class TestFinalizeOrphanedWorkflowRuns:
    """At startup, the workflow runs a killed worker left running are failed
    through ReportWorkflowRun — the API's failed transition is what raises
    the notification, once."""

    @pytest.fixture(autouse=True)
    def _clean(self) -> Iterator[None]:
        yield
        main._recorder = None

    @staticmethod
    def _orphan(run_id: str = "r1", workflow_id: str = "w1") -> WorkflowRunReport:
        return WorkflowRunReport(
            run_id=run_id,
            workflow_id=workflow_id,
            status="failed",
            trigger="schedule",
            started_at="2026-01-01T00:00:00+00:00",
            error_message="worker restarted mid-run, between steps",
        )

    def test_orphans_are_reported_failed(self) -> None:
        main._recorder = mock_recorder()
        main._recorder.orphaned_workflow_runs.return_value = [
            self._orphan(),
            self._orphan("r2", "w2"),
        ]
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.DELIVERED

        main._finalize_orphans(client)

        sent = [c[0][0] for c in client.report_workflow_run.call_args_list]
        assert [(r.run_id, r.status) for r in sent] == [
            ("r1", "failed"),
            ("r2", "failed"),
        ]
        assert len(main._outbox) == 0

    def test_an_unreachable_api_retries_the_report_next_ticks(self) -> None:
        """Not a direct SQL write: that would fail the run without the
        notification. The report waits in the outbox (which also holds
        the workflow back) and, should it never land, the API's own stuck-run
        sweep fails the run and notifies."""
        main._recorder = mock_recorder()
        orphan = self._orphan()
        main._recorder.orphaned_workflow_runs.return_value = [orphan]
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.TRANSIENT

        main._finalize_orphans(client)

        entry = main._outbox.workflow_entry("w1")
        assert entry is not None
        assert (entry.report, entry.attempts) == (orphan, 1)

    def test_a_rejected_orphan_is_dropped(self) -> None:
        main._recorder = mock_recorder()
        main._recorder.orphaned_workflow_runs.return_value = [self._orphan()]
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.REJECTED

        main._finalize_orphans(client)

        assert len(main._outbox) == 0

    def test_no_recorder_no_orphan_check(self) -> None:
        main._recorder = None
        client = MagicMock()
        main._finalize_orphans(client)
        client.report_workflow_run.assert_not_called()


class TestServedWorkflowRunsOnce:
    """A workflow run id executes at most once per worker, as a pipeline's
    or a transformation's does (main._served_workflow): a served Run-now id
    whose final report the outbox still holds, or whose row has finished in
    the workspace database, is not run again — its report is sent again; a
    row still running, or a database that cannot be asked, waits."""

    RUN = "pend-1"

    @pytest.fixture(autouse=True)
    def _setup(self) -> Iterator[None]:
        main._shutdown = False
        main._workflow_started_at.clear()
        main._redelivery_logged.clear()
        self.recorder = mock_recorder()
        main._recorder = self.recorder
        self.execute = patch("dlt_worker.main._execute_workflow").start()
        yield
        patch.stopall()
        main._recorder = None
        main._workflow_started_at.clear()
        main._redelivery_logged.clear()

    def _run(self, rec: _Recorder) -> None:
        main._run_due_workflows(rec.client, main._Tick(), [])

    def _served(self, **overrides: Any) -> WorkflowConfig:
        return _wf(trigger_now=True, pending_run_id=self.RUN, **overrides)

    @staticmethod
    def _final(run_id: str = RUN, status: str = "success") -> WorkflowRunReport:
        report = _wf_report()
        report.run_id, report.status, report.trigger = run_id, status, "manual"
        return report

    def test_kept_report_past_the_hold_back_bound_is_sent_not_rerun(self) -> None:
        """The old hole: after _WORKFLOW_REPORT_MAX_ATTEMPTS the workflow was
        no longer held back, and the same served id ran again, reloading its
        steps. Now the id is checked first: its kept report goes out."""
        kept = self._final()
        _keep(kept, attempts=main._WORKFLOW_REPORT_MAX_ATTEMPTS)
        assert not main._held_back(self._served())
        rec = _Recorder([self._served()])
        rec.accept = ReportResult.TRANSIENT

        with patch("dlt_worker.main.telemetry.add_event") as event:
            self._run(rec)
            self._run(rec)

        self.execute.assert_not_called()
        self.recorder.finished_workflow_run.assert_not_called()
        assert rec.sent == [kept, kept]
        assert event.call_args_list[0].args == (
            "run.already_finished",
            {
                telemetry.ATTR_RUN_ID: self.RUN,
                "dlt_worker.redelivered_from": "outbox",
            },
        )
        entry = main._outbox.get(report_outbox.WORKFLOW, self.RUN)
        assert entry is not None and entry.attempts == 12

        rec.accept = ReportResult.DELIVERED
        self._run(rec)
        assert len(main._outbox) == 0
        self.execute.assert_not_called()

    @pytest.mark.parametrize("status", ["failed", "cancelled"])
    def test_finished_row_is_sent_again_not_rerun(
        self, caplog: pytest.LogCaptureFixture, status: str
    ) -> None:
        """A cancelled run has finished too: never run again."""
        stored = self._final(status=status)
        self.recorder.finished_workflow_run.return_value = stored
        rec = _Recorder([self._served()])

        with caplog.at_level(logging.WARNING, logger="dlt_worker.main"):
            self._run(rec)

        self.execute.assert_not_called()
        self.recorder.finished_workflow_run.assert_called_once_with(self.RUN)
        assert rec.sent == [stored]
        assert "Workflow run pend-1 has already finished" in caplog.text
        assert len(main._outbox) == 0

    def test_running_row_is_held_back(self, caplog: pytest.LogCaptureFixture) -> None:
        self.recorder.finished_workflow_run.return_value = (
            workspace_db.RunLookup.STARTED
        )
        rec = _Recorder([self._served()])

        with (
            caplog.at_level(logging.WARNING, logger="dlt_worker.main"),
            patch("dlt_worker.main.telemetry.add_event") as event,
        ):
            self._run(rec)
            self._run(rec)

        self.execute.assert_not_called()
        assert rec.sent == []
        assert caplog.text.count("never recorded its end") == 1
        assert "stuck-run sweep" in caplog.text
        assert "run.already_started" in [c.args[0] for c in event.call_args_list]

    def test_unreadable_database_waits_a_tick(self) -> None:
        self.recorder.finished_workflow_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )
        rec = _Recorder([self._served()])

        with patch("dlt_worker.main.telemetry.add_event") as event:
            self._run(rec)

        self.execute.assert_not_called()
        assert rec.sent == []
        assert "run.finished_check_failed" in [c.args[0] for c in event.call_args_list]

    def test_unreadable_database_is_given_up_after_the_bound(self) -> None:
        self.recorder.finished_workflow_run.return_value = (
            workspace_db.RunLookup.UNREADABLE
        )
        rec = _Recorder([self._served()])

        for _ in range(main._SERVED_RUN_MAX_ATTEMPTS + 2):
            self._run(rec)

        self.execute.assert_not_called()
        [sent] = rec.sent
        assert (sent.run_id, sent.workflow_id, sent.status, sent.trigger) == (
            self.RUN,
            "w1",
            "failed",
            "manual",
        )
        assert [s.status for s in sent.step_runs] == ["skipped", "skipped"]
        assert "could not say whether" in sent.error_message

    def test_refused_resend_is_given_up_after_the_bound(self) -> None:
        stored = self._final()
        self.recorder.finished_workflow_run.return_value = stored
        rec = _Recorder([self._served()])
        rec.client.report_workflow_run.side_effect = None

        sent: list[WorkflowRunReport] = []

        def report(r: WorkflowRunReport) -> ReportResult:
            sent.append(copy.deepcopy(r))
            return ReportResult.REJECTED if r is stored else ReportResult.DELIVERED

        rec.client.report_workflow_run.side_effect = report

        for _ in range(main._SERVED_RUN_MAX_ATTEMPTS + 2):
            self._run(rec)

        self.execute.assert_not_called()
        assert [r.status for r in sent] == ["success"] * 10 + ["failed"]

    def test_unfinished_row_runs_under_its_id(self) -> None:
        rec = _Recorder([self._served()])

        self._run(rec)

        self.execute.assert_called_once()
        wf, trigger = self.execute.call_args.args[:2]
        assert (wf.pending_run_id, trigger) == (self.RUN, "manual")

    def test_finished_id_also_due_by_cron_runs_fresh(self) -> None:
        """The stale Run-now is satisfied by its report; the cron slot due
        as well is a run of its own, under a new id."""
        stored = self._final()
        self.recorder.finished_workflow_run.return_value = stored
        rec = _Recorder([self._served(schedule="0 3 * * *")])  # never run: due

        self._run(rec)

        assert rec.sent == [stored]
        self.execute.assert_called_once()
        wf, trigger = self.execute.call_args.args[:2]
        assert (wf.pending_run_id, wf.trigger_now, trigger) == ("", False, "schedule")

    def test_without_a_database_only_the_outbox_answers(self) -> None:
        main._recorder = None
        rec = _Recorder([self._served()])

        self._run(rec)

        self.execute.assert_called_once()

    def test_refused_kept_report_on_a_box_is_given_up_not_rerun(self) -> None:
        """A box: the database is the API's own and shows the served id
        pending, so only the outbox knows the run happened. Its kept report
        refused for good leaves the outbox; the id's marker still says it
        ran, so it is given up — reported failed once — never run again."""
        _keep(self._final(), attempts=main._WORKFLOW_REPORT_MAX_ATTEMPTS)
        rec = _Recorder([self._served()])
        rec.accept = ReportResult.REJECTED

        self._run(rec)
        assert main._outbox.get(report_outbox.WORKFLOW, self.RUN) is None
        rec.accept = ReportResult.DELIVERED
        for _ in range(3):
            self._run(rec)

        self.execute.assert_not_called()
        assert [r.status for r in rec.sent] == ["success", "failed"]
        assert "already started it" in rec.sent[-1].error_message

    def test_refused_flush_is_remembered_across_a_restart(self, tmp_path: Path) -> None:
        """The flush drops the refused report; a restarted worker (a new
        outbox on the same volume) still does not run the id."""
        main._outbox = report_outbox.ReportOutbox(str(tmp_path / "outbox"))
        _keep(self._final(), attempts=1)
        client = MagicMock()
        client.report_workflow_run.return_value = ReportResult.REJECTED
        main._flush_outbox(client)
        assert len(main._outbox) == 0

        main._outbox = report_outbox.ReportOutbox(str(tmp_path / "outbox"))
        rec = _Recorder([self._served()])
        self._run(rec)

        self.execute.assert_not_called()
        assert [r.status for r in rec.sent] == ["failed"]

    def test_killed_mid_run_with_every_report_missed_is_never_rerun(
        self, tmp_path: Path
    ) -> None:
        """The start mark is the only record of a workflow killed mid-run
        whose reports all missed (the row stays pending on a box): a
        restarted worker gives the served id up instead of loading its
        steps again."""
        main._outbox = report_outbox.ReportOutbox(str(tmp_path / "outbox"))
        main._outbox.mark_ran(report_outbox.WORKFLOW, self.RUN)

        main._outbox = report_outbox.ReportOutbox(str(tmp_path / "outbox"))
        rec = _Recorder([self._served()])
        self._run(rec)

        self.execute.assert_not_called()
        assert [r.status for r in rec.sent] == ["failed"]


def test_a_served_workflow_run_is_marked_before_its_first_step() -> None:
    main._shutdown = False
    seen: list[bool] = []
    with patch(
        "dlt_worker.main._run_workflow_step",
        side_effect=lambda *a: seen.append(
            main._outbox.ran(report_outbox.WORKFLOW, "pend-1")
        ),
    ):
        rec = _Recorder([])
        main._execute_workflow(
            _wf(trigger_now=True, pending_run_id="pend-1"),
            "manual",
            main._Tick(),
            {},
            rec.client,
        )
    assert seen and seen[0] is True


class TestStepRetryRereads(_TickHarness):
    @pytest.fixture(autouse=True)
    def _pipeline(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(config, "WORKFLOW_CANCEL_POLL_SECONDS", 0)
        _write_pipeline_yaml(self.checkout, "orders.yaml", P1, schedule=None)

    def _wf_with_retry(self) -> WorkflowConfig:
        return _wf(
            trigger_now=True, steps=[_step(0, "pipeline", P1, "orders", retries=1)]
        )

    def test_a_retry_runs_the_definition_saved_meanwhile(self) -> None:
        seen: list[str] = []

        def run(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            seen.append(cfg.dataset_name)
            if len(seen) == 1:
                _write_pipeline_yaml(
                    self.checkout,
                    "orders.yaml",
                    P1,
                    schedule=None,
                    dataset_name="fixed",
                )
                return _p_report(cfg, "failed")
            return _p_report(cfg)

        self.p_run.side_effect = run
        rec = _Recorder([self._wf_with_retry()])

        self._tick(rec)

        assert seen[1] == "fixed" != seen[0]
        assert rec.sent[-1].step_runs[0].status == "success"

    def test_a_target_disabled_meanwhile_ends_the_retries(self) -> None:
        def run(cfg: PipelineConfig, **_: Any) -> PipelineRunReport:
            _write_pipeline_yaml(
                self.checkout, "orders.yaml", P1, schedule=None, enabled=False
            )
            return _p_report(cfg, "failed")

        self.p_run.side_effect = run
        rec = _Recorder([self._wf_with_retry()])

        self._tick(rec)

        self.p_run.assert_called_once()
        step = rec.sent[-1].step_runs[0]
        # The step stays on the attempt that ran, linked to that attempt's run.
        assert (step.status, step.attempt) == ("failed", 1)
        assert (
            step.pipeline_run_id
            == rec.client.report_pipeline_run.call_args[0][0].run_id
        )
        assert step.error_message == "pipeline is disabled (in its definition file)"
