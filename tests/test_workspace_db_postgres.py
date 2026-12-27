"""The worker's SQL against a real Postgres with workspace-api's own schema.

test_workspace_db.py checks what the recorder sends over mocked
connections; these check what the statements do to real rows: the start
guard, end writes over finished rows, the finished-run rebuilds (with and
without a column a newer migration adds), the stale sweep and the startup
claim, and the workflow run check.

Marked ``db``: they need TEST_DATABASE_URL, a database migrated with
scripts/apply-workspace-api-migrations.sh (CI's "DB" job), and are skipped
without it. Every test starts from empty run tables.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import psycopg
import pytest

from dlt_worker import main, report_outbox, workspace_db
from dlt_worker.api_client import (
    PipelineRunReport,
    ReportResult,
    RunWarning,
    TransformationRunReport,
    WorkflowConfig,
    WorkflowRunReport,
    WorkflowStepConfig,
    WorkflowStepRunReport,
)
from dlt_worker.workspace_db import RunLookup, StartResult, WorkspaceRecorder

pytestmark = pytest.mark.db

SLUG = "acme"
T0 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
T1 = T0 + timedelta(minutes=5)


def _iso(t: datetime) -> str:
    return t.isoformat()


class _DB:
    """The test's own connection, and the rows every test hangs runs on."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.conn = psycopg.connect(url, autocommit=True)
        self.pipeline = str(uuid.uuid4())
        self.transformation = str(uuid.uuid4())
        self.workflow = str(uuid.uuid4())

    def sql(self, query: Any, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        cur = self.conn.execute(query, params)
        return cur.fetchall() if cur.description else []

    def seed(self) -> None:
        self.sql(
            "TRUNCATE pipeline_runs, transformation_runs, workflow_step_runs,"
            " workflow_runs, workflow_steps, workflows, transformations, pipelines"
            " CASCADE"
        )
        self.sql(
            "INSERT INTO pipelines (id, customer_slug, display_name, name,"
            " source_type, dataset_name) VALUES (%s, %s, 'Orders', 'orders',"
            " 'rest_api', 'orders')",
            (self.pipeline, SLUG),
        )
        self.sql(
            "INSERT INTO transformations (id, customer_slug, display_name, name)"
            " VALUES (%s, %s, 'Marts', 'marts')",
            (self.transformation, SLUG),
        )
        self.sql(
            "INSERT INTO workflows (id, customer_slug, display_name, name)"
            " VALUES (%s, %s, 'Nightly', 'nightly')",
            (self.workflow, SLUG),
        )

    def pipeline_run(self, status: str, **cols: Any) -> str:
        run_id = str(uuid.uuid4())
        values = {"started_at": T0, **cols}
        names = ", ".join(["id", "pipeline_id", "status", *values])
        marks = ", ".join(["%s"] * (3 + len(values)))
        self.sql(
            f"INSERT INTO pipeline_runs ({names}) VALUES ({marks})",  # type: ignore[arg-type]
            (run_id, self.pipeline, status, *values.values()),
        )
        return run_id

    def transformation_run(self, status: str, **cols: Any) -> str:
        run_id = str(uuid.uuid4())
        values = {"started_at": T0, **cols}
        names = ", ".join(["id", "transformation_id", "status", *values])
        marks = ", ".join(["%s"] * (3 + len(values)))
        self.sql(
            f"INSERT INTO transformation_runs ({names}) VALUES ({marks})",  # type: ignore[arg-type]
            (run_id, self.transformation, status, *values.values()),
        )
        return run_id

    def pipeline_row(self, run_id: str) -> tuple[Any, ...]:
        return self.sql(
            "SELECT status, started_at, completed_at, rows_loaded, error_message,"
            " warnings FROM pipeline_runs WHERE id = %s",
            (run_id,),
        )[0]


@pytest.fixture(scope="module")
def database_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL", "")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not set")
    return url


@pytest.fixture
def db(database_url: str) -> Iterator[_DB]:
    d = _DB(database_url)
    d.seed()
    workspace_db._missing_column_logged.clear()
    yield d
    d.conn.close()


@pytest.fixture
def recorder(db: _DB) -> WorkspaceRecorder:
    return WorkspaceRecorder(db.url)


@pytest.fixture
def without_warnings(db: _DB) -> Iterator[None]:
    """A database whose workspace-api migration 000011 has not landed."""
    db.sql("ALTER TABLE pipeline_runs DROP COLUMN warnings")
    try:
        yield
    finally:
        db.sql(
            "ALTER TABLE pipeline_runs"
            " ADD COLUMN IF NOT EXISTS warnings JSONB NOT NULL DEFAULT '[]'"
        )


def _p_report(db: _DB, run_id: str, status: str = "success") -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id=db.pipeline,
        status=status,
        started_at=_iso(T0),
        completed_at=_iso(T1),
        rows_loaded=7,
        error_message="" if status == "success" else "source exploded",
        run_id=run_id,
        warnings=[RunWarning("paginator_fallback", "one page", {"resource": "a"})],
    )


# --- the start guard ---


@pytest.mark.parametrize("status", ["success", "failed"])
def test_start_write_never_reopens_a_finished_row(
    db: _DB, recorder: WorkspaceRecorder, status: str
) -> None:
    run_id = db.pipeline_run(
        status, completed_at=T1, rows_loaded=3, error_message="old outcome"
    )
    before = db.pipeline_row(run_id)

    result = recorder.record_pipeline_run_start(run_id, db.pipeline, T1)

    assert result is StartResult.FINISHED
    assert db.pipeline_row(run_id) == before


@pytest.mark.parametrize("status", ["pending", "running"])
def test_start_write_resets_an_unfinished_row(
    db: _DB, recorder: WorkspaceRecorder, status: str
) -> None:
    run_id = db.pipeline_run(
        status,
        rows_loaded=3,
        error_message="last attempt",
        warnings=json.dumps([{"code": "x", "message": "y", "params": {}}]),
    )

    result = recorder.record_pipeline_run_start(run_id, db.pipeline, T1)

    assert result is StartResult.RECORDED
    assert db.pipeline_row(run_id) == ("running", T1, None, 0, "", [])


def test_start_write_inserts_a_new_row(db: _DB, recorder: WorkspaceRecorder) -> None:
    run_id = str(uuid.uuid4())
    assert recorder.record_pipeline_run_start(run_id, db.pipeline, T0) is (
        StartResult.RECORDED
    )
    assert db.pipeline_row(run_id)[0] == "running"


@pytest.mark.parametrize("status", ["success", "failed"])
def test_transformation_start_never_reopens_a_finished_row(
    db: _DB, recorder: WorkspaceRecorder, status: str
) -> None:
    run_id = db.transformation_run(status, completed_at=T1, models_total=4)

    result = recorder.record_transformation_run_start(run_id, db.transformation, T1)

    assert result is StartResult.FINISHED
    assert db.sql(
        "SELECT status, started_at, models_total FROM transformation_runs"
        " WHERE id = %s",
        (run_id,),
    ) == [(status, T0, 4)]


def test_transformation_start_resets_a_pending_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = db.transformation_run("pending", models_total=4, commit_sha="abc")

    result = recorder.record_transformation_run_start(run_id, db.transformation, T1)

    assert result is StartResult.RECORDED
    assert db.sql(
        "SELECT status, started_at, models_total, commit_sha, model_results"
        " FROM transformation_runs WHERE id = %s",
        (run_id,),
    ) == [("running", T1, 0, "", [])]


def test_start_write_without_the_warnings_column(
    db: _DB, recorder: WorkspaceRecorder, without_warnings: None
) -> None:
    run_id = db.pipeline_run("pending", rows_loaded=3)
    done = db.pipeline_run("success", completed_at=T1)

    assert recorder.record_pipeline_run_start(run_id, db.pipeline, T1) is (
        StartResult.RECORDED
    )
    assert recorder.record_pipeline_run_start(done, db.pipeline, T1) is (
        StartResult.FINISHED
    )
    assert db.sql(
        "SELECT status, rows_loaded FROM pipeline_runs WHERE id = %s", (run_id,)
    ) == [("running", 0)]


# --- end writes ---


def test_end_write_lands_over_a_finished_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    """The real outcome corrects a sweep's guess."""
    run_id = db.pipeline_run(
        "failed", completed_at=T1, error_message="worker restarted mid-run"
    )
    report = _p_report(db, run_id)

    assert recorder.record_pipeline_run_end(run_id, report) is ReportResult.DELIVERED

    assert db.pipeline_row(run_id) == (
        "success",
        T0,
        T1,
        7,
        "",
        [
            {
                "code": "paginator_fallback",
                "message": "one page",
                "params": {"resource": "a"},
            }
        ],
    )


def test_end_write_alone_leaves_a_complete_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    """The start write missed (a database blip): the end write inserts."""
    run_id = str(uuid.uuid4())
    report = _p_report(db, run_id, "failed")
    report.warnings = []

    assert recorder.record_pipeline_run_end(run_id, report) is ReportResult.DELIVERED

    assert db.pipeline_row(run_id) == ("failed", T0, T1, 7, "source exploded", [])


def test_end_write_keeps_the_rows_start_when_the_report_has_none(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = db.pipeline_run("running")
    report = _p_report(db, run_id)
    report.started_at = ""

    recorder.record_pipeline_run_end(run_id, report)

    assert db.pipeline_row(run_id)[1] == T0


def test_end_write_for_a_deleted_pipeline_is_rejected(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    """A row the database refuses for its content fails the same way every
    time: the outbox does not retry it."""
    report = _p_report(db, str(uuid.uuid4()))
    report.pipeline_id = str(uuid.uuid4())

    assert recorder.record_pipeline_run_end(report.run_id, report) is (
        ReportResult.REJECTED
    )


def test_end_write_without_the_warnings_column(
    db: _DB, recorder: WorkspaceRecorder, without_warnings: None
) -> None:
    run_id = db.pipeline_run("running")

    assert recorder.record_pipeline_run_end(run_id, _p_report(db, run_id)) is (
        ReportResult.DELIVERED
    )
    assert db.sql(
        "SELECT status, rows_loaded FROM pipeline_runs WHERE id = %s", (run_id,)
    ) == [("success", 7)]


def test_transformation_end_write_over_a_finished_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = db.transformation_run("failed", completed_at=T1)
    report = TransformationRunReport(
        transformation_id=db.transformation,
        status="success",
        started_at=_iso(T0),
        completed_at=_iso(T1),
        commit_sha="abc123",
        models_total=2,
        tests_total=1,
        model_results="",  # a run with no per-node results
        run_id=run_id,
    )

    assert recorder.record_transformation_run_end(run_id, report) is (
        ReportResult.DELIVERED
    )
    assert db.sql(
        "SELECT status, commit_sha, models_total, tests_total, model_results"
        " FROM transformation_runs WHERE id = %s",
        (run_id,),
    ) == [("success", "abc123", 2, 1, [])]


# --- finished-run rebuilds ---


def test_finished_pipeline_run_is_rebuilt_from_its_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = str(uuid.uuid4())
    sent = _p_report(db, run_id)
    sent.dlt_name = "orders_dlt"
    recorder.record_pipeline_run_end(run_id, sent)

    assert recorder.finished_pipeline_run(run_id, "orders_dlt") == sent


def test_finished_pipeline_run_without_the_warnings_column(
    db: _DB, recorder: WorkspaceRecorder, without_warnings: None
) -> None:
    run_id = db.pipeline_run("failed", completed_at=T1, error_message="boom")

    found = recorder.finished_pipeline_run(run_id)

    assert found == PipelineRunReport(
        pipeline_id=db.pipeline,
        status="failed",
        started_at=_iso(T0),
        completed_at=_iso(T1),
        error_message="boom",
        run_id=run_id,
    )


@pytest.mark.parametrize(
    ("status", "expected"),
    [("running", RunLookup.STARTED), ("pending", RunLookup.NOT_FINISHED)],
)
def test_unfinished_pipeline_run_lookup(
    db: _DB, recorder: WorkspaceRecorder, status: str, expected: RunLookup
) -> None:
    run_id = db.pipeline_run(status)
    assert recorder.finished_pipeline_run(run_id) is expected


def test_absent_and_unreadable_pipeline_run_lookup(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    assert recorder.finished_pipeline_run(str(uuid.uuid4())) is RunLookup.NOT_FINISHED
    # A value the database cannot compare with its ids reads as unknown
    # every time: the case the served-id wait bound exists for.
    assert recorder.finished_pipeline_run("not-a-uuid") is RunLookup.UNREADABLE


def test_finished_transformation_run_is_rebuilt_from_its_row(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = str(uuid.uuid4())
    results = [{"unique_id": "model.x.a", "status": "success"}]
    sent = TransformationRunReport(
        transformation_id=db.transformation,
        status="failed",
        started_at=_iso(T0),
        completed_at=_iso(T1),
        commit_sha="abc",
        models_total=3,
        models_failed=1,
        tests_total=2,
        tests_failed=1,
        model_results=json.dumps(results),
        error_message="model failed",
        run_id=run_id,
    )
    recorder.record_transformation_run_end(run_id, sent)

    found = recorder.finished_transformation_run(run_id)

    assert isinstance(found, TransformationRunReport)
    assert json.loads(found.model_results) == results
    found.model_results = sent.model_results
    assert found == sent
    assert (
        recorder.finished_transformation_run(db.transformation_run("running"))
        is RunLookup.STARTED
    )


# --- the stale sweep and the startup claim ---


def test_stale_sweep_fails_only_old_running_rows_not_kept(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    now = datetime.now(UTC)
    old = db.pipeline_run("running", started_at=now - timedelta(hours=3), rows_loaded=5)
    young = db.pipeline_run("running", started_at=now - timedelta(hours=1))
    kept = db.pipeline_run("running", started_at=now - timedelta(hours=3))
    done = db.pipeline_run("success", started_at=now - timedelta(hours=3))
    t_old = db.transformation_run("running", started_at=now - timedelta(hours=3))

    pipelines, transformations = recorder.finalize_stale_runs(exclude={kept})

    assert [(r.run_id, r.status, r.rows_loaded) for r in pipelines] == [
        (old, "failed", 5)
    ]
    assert pipelines[0].error_message == "worker restarted mid-run"
    assert [r.run_id for r in transformations] == [t_old]
    statuses = dict(db.sql("SELECT id::text, status FROM pipeline_runs"))
    assert statuses == {
        old: "failed",
        young: "running",
        kept: "running",
        done: "success",
    }
    # Run again: nothing is failed (or reported) twice.
    assert recorder.finalize_stale_runs(exclude={kept}) == ([], [])


def test_startup_claim_fails_every_running_row_but_the_kept(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    now = datetime.now(UTC)
    young = db.pipeline_run("running", started_at=now - timedelta(minutes=1))
    kept = db.pipeline_run("running", started_at=now - timedelta(minutes=1))
    db.pipeline_run("pending")

    pipelines, _ = recorder.claim_orphaned_runs(exclude={kept})

    assert [r.run_id for r in pipelines] == [young]
    assert db.pipeline_row(young)[0] == "failed"
    assert db.pipeline_row(kept)[0] == "running"


# --- the workflow run check ---


def _workflow_run(db: _DB, status: str, steps: list[tuple[str, str]]) -> str:
    """A workflow run with one step row per (kind, status)."""
    run_id = str(uuid.uuid4())
    db.sql(
        "INSERT INTO workflow_runs (id, workflow_id, status, trigger, started_at,"
        " completed_at, error_message) VALUES (%s, %s, %s, 'manual', %s, %s, %s)",
        (
            run_id,
            db.workflow,
            status,
            T0 if status != "pending" else None,
            T1 if status in ("success", "failed") else None,
            "step 2 failed" if status == "failed" else "",
        ),
    )
    for position, (kind, step_status) in enumerate(steps):
        ref = db.pipeline if kind == "pipeline" else db.transformation
        linked = str(uuid.uuid4()) if step_status != "pending" else None
        db.sql(
            "INSERT INTO workflow_step_runs (workflow_run_id, position, kind,"
            " ref_id, name, status, pipeline_run_id, transformation_run_id,"
            " started_at, completed_at, error_message)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                run_id,
                position,
                kind,
                ref,
                kind[:5],
                step_status,
                linked if kind == "pipeline" else None,
                linked if kind == "transformation" else None,
                T0 if step_status != "pending" else None,
                T1 if step_status in ("success", "failed") else None,
                "boom" if step_status == "failed" else "",
            ),
        )
    return run_id


def test_finished_workflow_run_is_rebuilt_with_its_steps(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    run_id = _workflow_run(
        db, "failed", [("pipeline", "success"), ("transformation", "failed")]
    )

    found = recorder.finished_workflow_run(run_id)

    assert isinstance(found, WorkflowRunReport)
    assert (found.run_id, found.workflow_id, found.status, found.trigger) == (
        run_id,
        db.workflow,
        "failed",
        "manual",
    )
    assert (found.started_at, found.completed_at) == (_iso(T0), _iso(T1))
    assert found.error_message == "step 2 failed"
    steps = [(s.position, s.kind, s.ref_id, s.status) for s in found.step_runs]
    assert steps == [
        (0, "pipeline", db.pipeline, "success"),
        (1, "transformation", db.transformation, "failed"),
    ]
    assert found.step_runs[0].pipeline_run_id
    assert found.step_runs[0].transformation_run_id == ""
    assert found.step_runs[1].transformation_run_id
    assert found.step_runs[1].error_message == "boom"


@pytest.mark.parametrize(
    ("status", "expected"),
    [("running", RunLookup.STARTED), ("pending", RunLookup.NOT_FINISHED)],
)
def test_unfinished_workflow_run_lookup(
    db: _DB, recorder: WorkspaceRecorder, status: str, expected: RunLookup
) -> None:
    run_id = _workflow_run(db, status, [("pipeline", "pending")])
    assert recorder.finished_workflow_run(run_id) is expected


def test_absent_and_unreadable_workflow_run_lookup(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    assert recorder.finished_workflow_run(str(uuid.uuid4())) is RunLookup.NOT_FINISHED
    assert recorder.finished_workflow_run("not-a-uuid") is RunLookup.UNREADABLE


def test_served_workflow_id_that_finished_here_is_not_run_again(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    """The worker's whole path over the real row: the served id finished, so
    its report is rebuilt and sent again and no step runs."""
    run_id = _workflow_run(db, "success", [("pipeline", "success")])
    wf = WorkflowConfig(
        id=db.workflow,
        name="nightly",
        schedule=None,
        enabled=True,
        steps=[WorkflowStepConfig(0, "pipeline", db.pipeline, "orders", True)],
        trigger_now=True,
        pending_run_id=run_id,
    )
    client = MagicMock()
    client.get_workflow_configs.return_value = [wf]
    client.report_workflow_run.return_value = ReportResult.DELIVERED

    with (
        patch.object(main, "_recorder", recorder),
        patch.object(main, "_execute_workflow") as execute,
    ):
        main._run_due_workflows(client, main._Tick(), [])

    execute.assert_not_called()
    sent = client.report_workflow_run.call_args.args[0]
    assert (sent.run_id, sent.status) == (run_id, "success")
    assert sent.step_runs == [
        WorkflowStepRunReport(
            position=0,
            kind="pipeline",
            ref_id=db.pipeline,
            name="pipel",
            status="success",
            pipeline_run_id=sent.step_runs[0].pipeline_run_id,
            started_at=_iso(T0),
            completed_at=_iso(T1),
        )
    ]
    assert main._outbox.get(report_outbox.WORKFLOW, run_id) is None


def test_orphaned_workflow_runs_are_failed_from_their_rows(
    db: _DB, recorder: WorkspaceRecorder
) -> None:
    running = _workflow_run(
        db, "running", [("pipeline", "success"), ("transformation", "running")]
    )
    _workflow_run(db, "success", [("pipeline", "success")])

    [report] = recorder.orphaned_workflow_runs()

    assert (report.run_id, report.status) == (running, "failed")
    assert [s.status for s in report.step_runs] == ["success", "failed"]
