"""Tests for workspace_db: local-first run recording."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any, Self
from unittest.mock import MagicMock, patch

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

from dlt_worker import config, workspace_db
from dlt_worker.api_client import (
    PipelineRunReport,
    ReportResult,
    RunWarning,
    TransformationRunReport,
)
from dlt_worker.workspace_db import WorkspaceRecorder, _timestamp


class FakeConnection:
    """Collects executed statements; usable as a context manager."""

    def __init__(self, rowcount: int = 1) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.rowcount = rowcount

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def execute(self, query: str, params: tuple[Any, ...]) -> MagicMock:
        self.executed.append((query, params))
        cur = MagicMock()
        cur.rowcount = self.rowcount
        return cur


class OldSchemaConnection(FakeConnection):
    """A pipeline_runs table from before migration 000011 (no warnings)."""

    def execute(self, query: str, params: tuple[Any, ...]) -> MagicMock:
        self.executed.append((query, params))
        if "warnings" in query:
            raise psycopg.errors.UndefinedColumn('column "warnings" does not exist')
        cur = MagicMock()
        cur.rowcount = self.rowcount
        return cur


def _pipeline_report(status: str = "success") -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id="p1",
        status=status,
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:01:00+00:00",
        rows_loaded=42,
        error_message="" if status == "success" else "boom",
    )


def _transformation_report() -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id="t1",
        status="success",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:05:00+00:00",
        commit_sha="abc123",
        models_total=3,
        tests_total=2,
        model_results='[{"name": "m1"}]',
    )


# --- from_env ---


def test_from_env_off_by_default() -> None:
    config.WORKSPACE_DB_URL = ""
    assert workspace_db.from_env() is None


def test_from_env_returns_recorder_when_set() -> None:
    config.WORKSPACE_DB_URL = "postgres://localhost/workspace"
    try:
        recorder = workspace_db.from_env()
        assert recorder is not None
        assert recorder._dsn == "postgres://localhost/workspace"
    finally:
        config.WORKSPACE_DB_URL = ""


# --- _timestamp ---


def test_timestamp_empty_is_none() -> None:
    assert _timestamp("") is None


def test_timestamp_parses_zulu_suffix() -> None:
    parsed = _timestamp("2026-01-01T00:00:00Z")
    assert parsed == datetime(2026, 1, 1, tzinfo=UTC)


# --- write protocol ---


class TestWrites:
    def setup_method(self) -> None:
        self.conn = FakeConnection()
        self.recorder = WorkspaceRecorder("postgres://test/workspace")

    def _executed(self) -> tuple[str, tuple[Any, ...]]:
        assert len(self.conn.executed) == 1
        return self.conn.executed[0]

    def test_pipeline_run_start_inserts_running_row(self) -> None:
        started = datetime(2026, 1, 1, tzinfo=UTC)
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_pipeline_run_start("run-1", "p1", started)

        query, params = self._executed()
        assert "INSERT INTO pipeline_runs" in query
        assert "'running'" in query
        assert "ON CONFLICT (id) DO UPDATE" in query  # Run-now crash retry
        assert params == ("run-1", "p1", started)
        assert "warnings = DEFAULT" in query  # a retried row drops old warnings

    def test_pipeline_run_start_without_the_warnings_column(self) -> None:
        conn = OldSchemaConnection()
        started = datetime(2026, 1, 1, tzinfo=UTC)
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            self.recorder.record_pipeline_run_start("run-1", "p1", started)
        ((query, params),) = [e for e in conn.executed if "warnings" not in e[0]]
        assert "INSERT INTO pipeline_runs" in query
        assert params == ("run-1", "p1", started)

    def test_run_starts_never_reopen_a_finished_row(self) -> None:
        """Every start upsert (pipeline, its old-schema form, transformation)
        updates only a row that has not finished: workspace-api's terminal
        set, success, failed and cancelled."""
        started = datetime(2026, 1, 1, tzinfo=UTC)
        old = OldSchemaConnection()
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=old):
            self.recorder.record_pipeline_run_start("run-1", "p1", started)
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_transformation_run_start("run-2", "t1", started)
        queries = [q for q, _ in old.executed] + [q for q, _ in self.conn.executed]
        assert len(queries) == 3
        guards = [
            "WHERE NOT pipeline_runs.status IN ('success', 'failed', 'cancelled')",
            "WHERE NOT pipeline_runs.status IN ('success', 'failed', 'cancelled')",
            (
                "WHERE NOT transformation_runs.status IN"
                " ('success', 'failed', 'cancelled')"
            ),
        ]
        for query, guard in zip(queries, guards, strict=True):
            assert " ".join(query.split()).endswith(guard)

    def test_end_writes_carry_the_reports_start(self) -> None:
        """A start refused over a finished row left the last attempt's
        started_at; the end write puts this run's there (the row's own when
        the report has none)."""
        old = OldSchemaConnection()
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=old):
            self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_transformation_run_end(
                "run-2", _transformation_report()
            )
        queries = ["".join(q.split()) for q, _ in old.executed + self.conn.executed]
        assert len(queries) == 3
        for query, table in zip(
            queries,
            ["pipeline_runs", "pipeline_runs", "transformation_runs"],
            strict=True,
        ):
            assert (
                f"started_at=COALESCE(EXCLUDED.started_at,{table}.started_at)" in query
            )

    @pytest.mark.parametrize(
        ("rowcount", "expected"),
        [
            (1, workspace_db.StartResult.RECORDED),
            (0, workspace_db.StartResult.FINISHED),
        ],
    )
    def test_run_start_says_whether_the_row_had_finished(
        self, rowcount: int, expected: workspace_db.StartResult
    ) -> None:
        started = datetime(2026, 1, 1, tzinfo=UTC)
        for record in (
            self.recorder.record_pipeline_run_start,
            self.recorder.record_transformation_run_start,
        ):
            conn = FakeConnection(rowcount=rowcount)
            with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
                assert record("run-1", "x1", started) is expected

    def test_run_start_on_a_db_error_is_failed(self) -> None:
        started = datetime(2026, 1, 1, tzinfo=UTC)
        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            side_effect=psycopg.OperationalError("down"),
        ):
            assert (
                self.recorder.record_pipeline_run_start("run-1", "p1", started)
                is workspace_db.StartResult.FAILED
            )
            assert (
                self.recorder.record_transformation_run_start("run-1", "t1", started)
                is workspace_db.StartResult.FAILED
            )

    def test_pipeline_run_end_upserts_full_row(self) -> None:
        report = _pipeline_report("failed")
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_pipeline_run_end("run-1", report)

        query, params = self._executed()
        # Upsert: a complete row even if the start write was lost.
        assert "INSERT INTO pipeline_runs" in query
        assert "ON CONFLICT (id) DO UPDATE" in query
        assert params[0] == "run-1"
        assert params[1] == "p1"
        assert params[2] == "failed"
        assert params[3] == datetime(2026, 1, 1, tzinfo=UTC)
        assert params[5] == 42
        assert params[6] == "boom"

    def test_pipeline_run_end_writes_warnings(self) -> None:
        report = _pipeline_report()
        report.warnings = [
            RunWarning(
                code="paginator_fallback",
                message="resource 'orders': only the first page was read",
                params={"resource": "orders"},
            )
        ]
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_pipeline_run_end("run-1", report)

        query, params = self._executed()
        assert "warnings = EXCLUDED.warnings" in query
        assert isinstance(params[7], Jsonb)
        assert params[7].obj == [
            {
                "code": "paginator_fallback",
                "message": "resource 'orders': only the first page was read",
                "params": {"resource": "orders"},
            }
        ]

    def test_written_warnings_are_normalized(self) -> None:
        report = _pipeline_report()
        report.warnings = [
            RunWarning(code="bad code", message="dropped"),
            RunWarning(
                code="paginator_fallback",
                message="m" * 2001,
                params={"rows": 3},  # ty: ignore[invalid-argument-type]
            ),
        ]
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_pipeline_run_end("run-1", report)
        _, params = self._executed()
        assert params[7].obj == [
            {
                "code": "paginator_fallback",
                "message": "m" * 2000 + "\u2026",
                "params": {"rows": "3"},
            }
        ]

    def test_no_warnings_are_written_as_an_empty_list(self) -> None:
        """A retried Run-now id reuses its row: [] clears the last attempt's."""
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
        _, params = self._executed()
        assert params[7].obj == []

    def test_a_database_without_the_warnings_column_still_gets_the_run(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Migration 000011 may not have landed where this worker runs."""
        conn = OldSchemaConnection()
        workspace_db._missing_column_logged.clear()
        report = _pipeline_report()
        report.warnings = [RunWarning(code="paginator_fallback", message="m")]
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn),
            caplog.at_level(logging.WARNING, logger="dlt_worker.workspace_db"),
        ):
            self.recorder.record_pipeline_run_end("run-1", report)
            self.recorder.record_pipeline_run_end("run-2", report)

        written = [params for query, params in conn.executed if "warnings" not in query]
        assert [p[0] for p in written] == ["run-1", "run-2"]
        assert all(len(p) == 7 for p in written)
        assert sum("no column" in r.getMessage() for r in caplog.records) == 1
        # Not an error: the run is recorded in full apart from its warnings.
        assert not any(r.levelno >= logging.ERROR for r in caplog.records)

    def test_other_errors_are_not_retried(self) -> None:
        conn = FakeConnection()
        calls = []

        def broken(query: str, params: tuple[Any, ...]) -> Any:
            calls.append(query)
            raise psycopg.errors.UndefinedTable("relation does not exist")

        conn.execute = broken
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
        assert len(calls) == 1

    def test_transformation_run_end_writes_all_columns(self) -> None:
        report = _transformation_report()
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            self.recorder.record_transformation_run_end("run-2", report)

        query, params = self._executed()
        assert "INSERT INTO transformation_runs" in query
        assert "::jsonb" in query  # model_results is a JSON string
        assert params[0] == "run-2"
        assert params[5] == "abc123"
        assert params[10] == '[{"name": "m1"}]'

    def test_db_error_is_swallowed(self) -> None:
        """A workspace DB failure must never propagate into the run loop."""
        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            side_effect=RuntimeError("connection refused"),
        ):
            self.recorder.record_pipeline_run_start("run-1", "p1", datetime.now(UTC))
            self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
            self.recorder.finalize_stale_runs()

    def test_finalize_stale_runs_sweeps_both_tables(self) -> None:
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=False),
        ):
            self.recorder.finalize_stale_runs({"kept-2", "kept-1"})

        assert len(self.conn.executed) == 2
        queries = [q for q, _ in self.conn.executed]
        assert "UPDATE pipeline_runs" in queries[0]
        assert "UPDATE transformation_runs" in queries[1]
        for query, params in self.conn.executed:
            assert "ELSE 'failed' END" in query
            assert "started_at < now() - %s::interval" in query
            assert "RETURNING" in query
            # Older than 2 hours, never a run whose real report the worker
            # still holds, and none cancelled: the sweep has no cancel set.
            assert params == (
                [],
                [],
                workspace_db._ORPHANED_CANCELLED,
                "worker restarted mid-run",
                "2 hours",
                "2 hours",
                ["kept-1", "kept-2"],
            )

    def test_finalize_stale_runs_returns_the_failed_rows_as_reports(self) -> None:
        """So main reports them and the API raises the failure notification:
        failed in SQL alone, they would fail in silence."""
        started = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        done = datetime(2026, 1, 1, 5, 5, tzinfo=UTC)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        p_cur, t_cur = MagicMock(), MagicMock()
        failed = ("failed", "worker restarted mid-run")
        p_cur.fetchall.return_value = [("pr-1", "p1", started, done, 0, *failed)]
        t_cur.fetchall.return_value = [
            ("tr-1", "t1", started, done, "", 0, 0, 0, 0, "[]", *failed)
        ]
        conn.execute.side_effect = [p_cur, t_cur]
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            pipelines, transformations = self.recorder.finalize_stale_runs()

        assert [(r.run_id, r.status, r.error_message) for r in pipelines] == [
            ("pr-1", "failed", "worker restarted mid-run")
        ]
        assert [(r.run_id, r.transformation_id) for r in transformations] == [
            ("tr-1", "t1")
        ]

    def test_finalize_stale_runs_swallows_db_errors(self) -> None:
        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            side_effect=RuntimeError("connection refused"),
        ):
            assert self.recorder.finalize_stale_runs() == ([], [])

    @pytest.mark.parametrize(
        ("error", "expected"),
        [
            (RuntimeError("connection refused"), ReportResult.TRANSIENT),
            (psycopg.OperationalError("server closed"), ReportResult.TRANSIENT),
            (psycopg.errors.ForeignKeyViolation("no pipeline"), ReportResult.REJECTED),
            (psycopg.errors.InvalidDatetimeFormat("bad"), ReportResult.REJECTED),
        ],
    )
    def test_end_writes_say_whether_to_write_again(
        self, error: Exception, expected: ReportResult
    ) -> None:
        """The outbox writes an end write again only when that can help: a
        database that is down, not a row it refuses for its content."""
        with patch("dlt_worker.workspace_db.psycopg.connect", side_effect=error):
            assert (
                self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
                is expected
            )
            assert (
                self.recorder.record_transformation_run_end(
                    "run-1", _transformation_report()
                )
                is expected
            )

    def test_end_writes_that_land_are_delivered(self) -> None:
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn):
            assert (
                self.recorder.record_pipeline_run_end("run-1", _pipeline_report())
                is ReportResult.DELIVERED
            )

    def test_finalize_stale_runs_leaves_workflow_runs_alone(self) -> None:
        """Workflow runs are not swept by SQL: the orphans of a restart are
        failed through the API (orphaned_workflow_runs + main), so the
        failure notification fires, and the API's own step-liveness sweep
        covers the rest."""
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=self.conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
        ):
            self.recorder.finalize_stale_runs()

        queries = [q for q, _ in self.conn.executed]
        assert len(queries) == 2
        assert not any("workflow" in q for q in queries)

    def test_claim_orphaned_runs_fails_every_running_row(self) -> None:
        """At startup every `running` row is an orphan, whatever its age:
        one atomic UPDATE ... RETURNING per table, no interval, and each
        claimed row comes back as the failure report that carries its own
        columns (the API's update overwrites them)."""
        started = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        done = datetime(2026, 1, 1, 3, 5, tzinfo=UTC)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        p_cur, t_cur = MagicMock(), MagicMock()
        failed = ("failed", "worker restarted mid-run")
        p_cur.fetchall.return_value = [("pr-1", "p1", started, done, 7, *failed)]
        t_cur.fetchall.return_value = [
            ("tr-1", "t1", started, done, "abc", 3, 0, 2, 0, "[]", *failed)
        ]
        conn.execute.side_effect = [p_cur, t_cur]
        cancels = workspace_db.WorkflowCancels(
            runs=frozenset({"wr-9"}), step_runs=frozenset({"pr-9"})
        )
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            pipelines, transformations = self.recorder.claim_orphaned_runs(
                {"kept"}, cancels
            )

        # The cancels are the caller's one reading: none read here.
        assert len(conn.execute.call_args_list) == 2
        calls = [c[0] for c in conn.execute.call_args_list]
        assert "UPDATE pipeline_runs" in calls[0][0]
        assert "UPDATE transformation_runs" in calls[1][0]
        for query, params in calls:
            assert "WHERE status = 'running'" in query
            assert "RETURNING" in query
            # No age margin; a run whose real report is kept is left alone;
            # the step runs of a workflow run being cancelled end cancelled.
            assert params == (
                ["pr-9"],
                ["pr-9"],
                workspace_db._ORPHANED_CANCELLED,
                "worker restarted mid-run",
                None,
                None,
                ["kept"],
            )
        assert pipelines == [
            PipelineRunReport(
                pipeline_id="p1",
                status="failed",
                started_at=started.isoformat(),
                completed_at=done.isoformat(),
                rows_loaded=7,
                error_message="worker restarted mid-run",
                run_id="pr-1",
            )
        ]
        assert transformations == [
            TransformationRunReport(
                transformation_id="t1",
                status="failed",
                started_at=started.isoformat(),
                completed_at=done.isoformat(),
                commit_sha="abc",
                models_total=3,
                tests_total=2,
                model_results="[]",
                error_message="worker restarted mid-run",
                run_id="tr-1",
            )
        ]

    def test_claim_orphaned_runs_swallows_db_errors(self) -> None:
        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            side_effect=RuntimeError("connection refused"),
        ):
            assert self.recorder.claim_orphaned_runs((), workspace_db.NO_CANCELS) == (
                [],
                [],
            )

    def test_orphaned_workflow_runs_become_failure_reports(self) -> None:
        """Every running workflow run, whatever its age, comes back as the
        report that fails it: the running step failed (its run id kept),
        steps that never ran skipped, finished steps as they were."""
        started = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        runs_cur, steps_cur = MagicMock(), MagicMock()
        runs_cur.fetchall.return_value = [("run-1", "wf-1", "schedule", started)]
        steps_cur.fetchall.return_value = [
            ("run-1", 0, "pipeline", "p0", "orders", "success", "pr-0", "",
             started, started, "", 1),
            ("run-1", 1, "pipeline", "p1", "customers", "running", "pr-1", "",
             started, None, "", 2),
            ("run-1", 2, "transformation", "t1", "marts", "pending", "", "",
             None, None, "", 0),
        ]  # fmt: skip
        conn.execute.side_effect = [runs_cur, steps_cur]
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
        ):
            reports = self.recorder.orphaned_workflow_runs(
                {"kept"}, workspace_db.NO_CANCELS
            )

        query, params = conn.execute.call_args_list[0][0]
        assert "status = 'running'" in query
        assert "interval" not in query
        # A run whose real final report the worker still holds is not an orphan.
        assert "id::text <> ALL(%s::text[])" in query
        assert params == (["kept"],)
        assert len(reports) == 1
        r = reports[0]
        assert (r.run_id, r.workflow_id, r.status, r.trigger) == (
            "run-1",
            "wf-1",
            "failed",
            "schedule",
        )
        assert r.started_at == started.isoformat()
        assert r.completed_at
        assert r.error_message == (
            "step 2 (pipeline 'customers') failed: worker restarted mid-run"
        )
        assert [s.status for s in r.step_runs] == ["success", "failed", "skipped"]
        assert [s.pipeline_run_id for s in r.step_runs] == ["pr-0", "pr-1", ""]
        assert r.step_runs[1].error_message.startswith("worker restarted mid-run")
        assert r.step_runs[1].completed_at
        assert r.step_runs[0].completed_at == started.isoformat()
        assert [s.attempt for s in r.step_runs] == [1, 2, 0]

    def test_orphaned_workflow_run_being_cancelled_is_reported_cancelled(
        self,
    ) -> None:
        """A run whose cancel was asked for: the worker stopped before it
        acted on it, and stopped is what was asked — the running step
        cancelled, the rest skipped, the run cancelled."""
        started = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        runs_cur, steps_cur = MagicMock(), MagicMock()
        runs_cur.fetchall.return_value = [("run-1", "wf-1", "manual", started)]
        steps_cur.fetchall.return_value = [
            ("run-1", 0, "pipeline", "p0", "orders", "success", "pr-0", "",
             started, started, "", 1),
            ("run-1", 1, "transformation", "t1", "marts", "running", "", "tr-1",
             started, None, "", 1),
            ("run-1", 2, "pipeline", "p2", "more", "pending", "", "",
             None, None, "", 0),
        ]  # fmt: skip
        conn.execute.side_effect = [runs_cur, steps_cur]
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
        ):
            [r] = self.recorder.orphaned_workflow_runs(
                (), workspace_db.WorkflowCancels(runs=frozenset({"run-1"}))
            )

        query = " ".join(conn.execute.call_args_list[0][0][0].split())
        # The cancel is the caller's reading, never read again here.
        assert "cancel_requested_at" not in query
        assert r.status == "cancelled"
        assert r.error_message == (
            "cancelled while step 2 (transformation 'marts') ran (the worker restarted)"
        )
        assert [s.status for s in r.step_runs] == ["success", "cancelled", "skipped"]
        assert r.step_runs[1].transformation_run_id == "tr-1"
        assert r.step_runs[1].error_message == workspace_db._ORPHANED_CANCELLED
        assert r.step_runs[1].completed_at

    def test_cancelled_between_steps_orphan(self) -> None:
        started = datetime(2026, 1, 1, 3, 0, tzinfo=UTC)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        runs_cur, steps_cur = MagicMock(), MagicMock()
        runs_cur.fetchall.return_value = [("run-1", "wf-1", "manual", started)]
        steps_cur.fetchall.return_value = [
            ("run-1", 0, "pipeline", "p0", "orders", "success", "pr-0", "",
             started, started, "", 1),
            ("run-1", 1, "pipeline", "p2", "more", "pending", "", "",
             None, None, "", 0),
        ]  # fmt: skip
        conn.execute.side_effect = [runs_cur, steps_cur]
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
        ):
            [r] = self.recorder.orphaned_workflow_runs(
                (), workspace_db.WorkflowCancels(runs=frozenset({"run-1"}))
            )

        assert (r.status, r.error_message) == (
            "cancelled",
            "cancelled between steps (the worker restarted)",
        )
        assert [s.status for s in r.step_runs] == ["success", "skipped"]

    def test_workflow_cancels_are_read_from_running_cancelled_runs(self) -> None:
        """One query: the runs being cancelled, and their running steps'
        runs (a run between steps has none)."""
        cur = MagicMock()
        cur.fetchall.return_value = [("wr-1", "pr-1"), ("wr-2", "tr-1"), ("wr-3", None)]
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.execute.return_value = cur
        with (
            patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn),
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
        ):
            got = self.recorder.workflow_cancels({"kept"})
        assert got == workspace_db.WorkflowCancels(
            runs=frozenset({"wr-1", "wr-2", "wr-3"}),
            step_runs=frozenset({"pr-1", "tr-1"}),
        )
        assert conn.execute.call_count == 1
        query, params = conn.execute.call_args[0]
        flat = " ".join(query.split())
        assert "r.status = 'running'" in flat
        assert "s.status = 'running'" in flat
        assert "to_jsonb(r) ->> 'cancel_requested_at'" in flat
        assert params == (["kept"],)

    def test_workflow_cancels_without_tables_or_db(self) -> None:
        with patch.object(
            self.recorder, "_workflow_tables_present", return_value=False
        ):
            assert self.recorder.workflow_cancels(()) == workspace_db.NO_CANCELS
        with (
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
            patch(
                "dlt_worker.workspace_db.psycopg.connect",
                side_effect=RuntimeError("connection refused"),
            ),
        ):
            assert self.recorder.workflow_cancels(()) == workspace_db.NO_CANCELS

    def test_orphaned_workflow_runs_without_tables_or_db(self) -> None:
        with patch.object(
            self.recorder, "_workflow_tables_present", return_value=False
        ):
            assert (
                self.recorder.orphaned_workflow_runs((), workspace_db.NO_CANCELS) == []
            )
        with (
            patch.object(self.recorder, "_workflow_tables_present", return_value=True),
            patch(
                "dlt_worker.workspace_db.psycopg.connect",
                side_effect=RuntimeError("connection refused"),
            ),
        ):
            assert (
                self.recorder.orphaned_workflow_runs((), workspace_db.NO_CANCELS) == []
            )

    def test_workflow_tables_probe(self) -> None:
        """The probe answers from to_regclass and a broken connection
        means "absent" — never an exception into the sweep."""
        cur = MagicMock()
        cur.fetchone.return_value = (False,)
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.execute.return_value = cur
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            assert self.recorder._workflow_tables_present() is False
            cur.fetchone.return_value = (True,)
            assert self.recorder._workflow_tables_present() is True
        assert "to_regclass('workflow_runs')" in conn.execute.call_args[0][0]

        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            side_effect=RuntimeError("connection refused"),
        ):
            assert self.recorder._workflow_tables_present() is False

    def _reading(self, row: tuple[Any, ...] | None) -> MagicMock:
        cur = MagicMock()
        cur.fetchone.return_value = row
        conn = MagicMock()
        conn.__enter__.return_value = conn
        conn.execute.return_value = cur
        return conn

    def test_finished_pipeline_run_is_rebuilt_from_its_row(self) -> None:
        """The report a run already finished here is sent again with: the
        row's own columns, warnings included, under the run's id."""
        started = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
        done = datetime(2026, 1, 1, 10, 4, tzinfo=UTC)
        conn = self._reading(
            (
                "p1",
                "success",
                started,
                done,
                42,
                "",
                [
                    {
                        "code": "paginator_fallback",
                        "message": "one page",
                        "params": {"resource": "orders"},
                    },
                    "not a warning",
                ],
            )
        )
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            report = self.recorder.finished_pipeline_run("run-1", "orders_dlt")

        assert report == PipelineRunReport(
            pipeline_id="p1",
            status="success",
            started_at=started.isoformat(),
            completed_at=done.isoformat(),
            rows_loaded=42,
            error_message="",
            run_id="run-1",
            warnings=[
                RunWarning(
                    code="paginator_fallback",
                    message="one page",
                    params={"resource": "orders"},
                )
            ],
            dlt_name="orders_dlt",
        )
        query, params = conn.execute.call_args[0]
        assert params == ("run-1",)
        flat = " ".join(query.split())
        # Only a finished row, and warnings read so that a database without
        # the column reads as none instead of failing the statement.
        assert "r.status IN ('success', 'failed', 'cancelled')" in flat
        assert "to_jsonb(r) -> 'warnings'" in flat

    def test_finished_transformation_run_is_rebuilt_from_its_row(self) -> None:
        started = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
        done = datetime(2026, 1, 1, 10, 4, tzinfo=UTC)
        conn = self._reading(
            ("t1", "failed", started, done, "abc", 3, 1, 2, 0, '[{"n": 1}]', "boom")
        )
        with patch("dlt_worker.workspace_db.psycopg.connect", return_value=conn):
            report = self.recorder.finished_transformation_run("run-7")

        assert report == TransformationRunReport(
            transformation_id="t1",
            status="failed",
            started_at=started.isoformat(),
            completed_at=done.isoformat(),
            commit_sha="abc",
            models_total=3,
            models_failed=1,
            tests_total=2,
            tests_failed=0,
            model_results='[{"n": 1}]',
            error_message="boom",
            run_id="run-7",
        )
        query, _ = conn.execute.call_args[0]
        assert "transformation_runs.status IN ('success', 'failed', 'cancelled')" in (
            " ".join(query.split())
        )

    def test_finished_run_missing_or_unreadable(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """No finished row and a failed read are told apart: the caller runs
        a run that has not finished, and waits on one it cannot check."""
        not_finished = workspace_db.RunLookup.NOT_FINISHED
        unreadable = workspace_db.RunLookup.UNREADABLE
        with patch(
            "dlt_worker.workspace_db.psycopg.connect", return_value=self._reading(None)
        ):
            assert self.recorder.finished_pipeline_run("run-1") is not_finished
            assert self.recorder.finished_transformation_run("run-1") is not_finished
        with (
            caplog.at_level(logging.WARNING),
            patch(
                "dlt_worker.workspace_db.psycopg.connect",
                side_effect=psycopg.OperationalError("down"),
            ),
        ):
            assert self.recorder.finished_pipeline_run("run-1") is unreadable
            assert self.recorder.finished_transformation_run("run-1") is unreadable
        assert "could not read the finished pipeline run run-1" in caplog.text

    def test_running_row_reads_as_started(self) -> None:
        started = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
        with patch(
            "dlt_worker.workspace_db.psycopg.connect",
            return_value=self._reading(("p1", "running", started, None, 0, "", [])),
        ):
            assert (
                self.recorder.finished_pipeline_run("run-1")
                is workspace_db.RunLookup.STARTED
            )
        row = ("t1", "running", started, None, "", 0, 0, 0, 0, "[]", "")
        with patch(
            "dlt_worker.workspace_db.psycopg.connect", return_value=self._reading(row)
        ) as connect:
            assert (
                self.recorder.finished_transformation_run("run-1")
                is workspace_db.RunLookup.STARTED
            )
        query = " ".join(connect.return_value.execute.call_args[0][0].split())
        assert "status = 'running' OR transformation_runs.status IN" in query


# --- PG* fallback (config.load() removed the variables from the env) ---


def _connect_params(recorder: WorkspaceRecorder) -> dict[str, Any]:
    """The connection parameters the recorder hands psycopg."""
    with patch(
        "dlt_worker.workspace_db.psycopg.connect", return_value=FakeConnection()
    ) as connect:
        recorder.record_pipeline_run_start(
            "run-1", "p1", datetime(2026, 1, 1, tzinfo=UTC)
        )
    return {**conninfo_to_dict(connect.call_args.args[0]), **connect.call_args.kwargs}


def test_env_password_fills_a_dsn_without_one() -> None:
    recorder = WorkspaceRecorder(
        "postgres://dlt_worker@db:5432/workspace", {"password": "from-env"}
    )
    params = _connect_params(recorder)
    assert params["password"] == "from-env"
    assert params["user"] == "dlt_worker"
    assert params["host"] == "db"


def test_dsn_parameters_win_over_env() -> None:
    recorder = WorkspaceRecorder(
        "postgres://dlt_worker:in-url@db:5432/workspace?sslmode=disable",
        {"password": "from-env", "user": "other", "sslmode": "require"},
    )
    params = _connect_params(recorder)
    assert params["password"] == "in-url"
    assert params["user"] == "dlt_worker"
    assert params["sslmode"] == "disable"


def test_explicit_connect_timeout_wins_over_env() -> None:
    recorder = WorkspaceRecorder(
        "postgres://db/workspace", {"connect_timeout": "300", "password": "p"}
    )
    with patch(
        "dlt_worker.workspace_db.psycopg.connect", return_value=FakeConnection()
    ) as connect:
        recorder.record_pipeline_run_start(
            "run-1", "p1", datetime(2026, 1, 1, tzinfo=UTC)
        )
    assert connect.call_args.kwargs["connect_timeout"] == 10
    assert conninfo_to_dict(connect.call_args.args[0])["password"] == "p"


def test_from_env_passes_the_taken_params(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "WORKSPACE_DB_URL", "postgres://u@db/workspace")
    monkeypatch.setattr(config, "WORKSPACE_DB_PG_PARAMS", {"password": "pw"})
    recorder = workspace_db.from_env()
    assert recorder is not None
    assert _connect_params(recorder)["password"] == "pw"
