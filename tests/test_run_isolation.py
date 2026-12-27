"""Tests for subprocess-per-run isolation of pipelines and dbt runs."""

from __future__ import annotations

import multiprocessing
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from dlt_worker import config
from dlt_worker.api_client import (
    PipelineConfig,
    PipelineRunReport,
    TransformationConfig,
    TransformationRunReport,
)
from dlt_worker.run_isolation import (
    _child_main,
    _supervise,
    _transformation_child_main,
    run_pipeline_isolated,
    run_transformation_isolated,
)


def _make_config(**overrides: Any) -> PipelineConfig:
    defaults: dict[str, Any] = {
        "id": "p1",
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


def _success_report(cfg: PipelineConfig) -> PipelineRunReport:
    return PipelineRunReport(
        pipeline_id=cfg.id,
        status="success",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:01:00+00:00",
        rows_loaded=42,
    )


def test_disabled_runs_in_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", False)
    cfg = _make_config()
    report = _success_report(cfg)
    with patch("dlt_worker.pipeline_runner.run_pipeline", return_value=report) as m:
        result = run_pipeline_isolated(cfg)
    m.assert_called_once_with(cfg)
    assert result is report


def test_child_main_sends_report_over_pipe(monkeypatch: pytest.MonkeyPatch) -> None:
    """The child entry re-applies config + the iceberg patch and pipes the
    report back (exercised in-process so the collaborators can be mocked)."""
    cfg = _make_config()
    report = _success_report(cfg)
    recv_conn, send_conn = multiprocessing.Pipe(duplex=False)

    with (
        patch("dlt_worker.run_isolation.config") as mock_config,
        patch("dlt_worker.run_isolation.iceberg_stream") as mock_stream,
        patch("dlt_worker.run_isolation.logging"),
        # Exercised in-process: the real os.setsid() would make the pytest
        # process itself a new session leader (and fail outright if a
        # previous in-process test already made it one).
        patch("dlt_worker.run_isolation.os.setsid"),
        patch("dlt_worker.pipeline_runner.run_pipeline", return_value=report) as m_run,
    ):
        mock_config.ICEBERG_LOAD_CHUNK_ROWS = 200_000
        mock_config.ICEBERG_LOAD_COMMIT_EVERY = 20
        mock_config.ICEBERG_CREDENTIAL_REFRESH_SECONDS = 900
        _child_main(send_conn, cfg, {})

    mock_config.load.assert_called_once_with()
    mock_stream.apply.assert_called_once_with(200_000, 20, 900)
    m_run.assert_called_once_with(cfg)
    assert recv_conn.recv() == report
    recv_conn.close()


def test_child_death_becomes_failed_report(monkeypatch: pytest.MonkeyPatch) -> None:
    """A child that exits without sending a report (here: config.load()
    failing on missing env, standing in for an OOM kill) must surface as a
    failed run, not an exception or a hang."""
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", True)
    # Guarantee the spawned child's config.load() exits: _require treats an
    # empty value as missing.
    monkeypatch.setenv("CUSTOMER_SLUG", "")

    cfg = _make_config()
    report = run_pipeline_isolated(cfg)

    assert report.status == "failed"
    assert report.pipeline_id == cfg.id
    assert "died without reporting" in report.error_message
    assert "exit code 1" in report.error_message
    assert report.started_at and report.completed_at


class _HungProc:
    """Stands in for a run child wedged in a network read: alive, never
    sends, ignores nothing — until terminated."""

    exitcode = None
    pid = 424242

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.alive = True
        self.terminated = False
        self.killed = False

    def start(self) -> None:
        pass

    def is_alive(self) -> bool:
        return self.alive

    def terminate(self) -> None:
        self.terminated = True
        self.alive = False

    def kill(self) -> None:
        self.killed = True
        self.alive = False

    def join(self, timeout: float | None = None) -> None:
        pass


def test_hung_child_is_killed_at_the_wall_clock_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B4: a child that never reports must not block the poll loop forever —
    the deadline expires, the child is terminated, and a failed run report
    comes back."""
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", True)
    monkeypatch.setattr(config, "PIPELINE_RUN_TIMEOUT_SECONDS", 1)

    real_recv, real_send = multiprocessing.Pipe(duplex=False)
    proc = _HungProc()

    class _KeepAliveSend:
        """close() is a no-op so the pipe never reaches EOF, like a live
        child holding its end."""

        def close(self) -> None:
            pass

    fake_ctx = type(
        "FakeCtx",
        (),
        {
            "Pipe": staticmethod(lambda duplex: (real_recv, _KeepAliveSend())),
            "Process": staticmethod(lambda **kwargs: proc),
        },
    )

    cfg = _make_config()
    with (
        patch(
            "dlt_worker.run_isolation.multiprocessing.get_context",
            return_value=fake_ctx,
        ),
        patch("dlt_worker.run_isolation.os.killpg", side_effect=ProcessLookupError),
    ):
        report = run_pipeline_isolated(cfg)

    real_send.close()

    assert report.status == "failed"
    assert "wall-clock limit" in report.error_message
    assert proc.terminated is True


# --- transformations ---


def _make_transformation(**overrides: Any) -> TransformationConfig:
    defaults: dict[str, Any] = {
        "id": "t1",
        "name": "test-transformation",
        "repo_url": "https://git.example.com/dbt.git",
        "repo_ref": "main",
        "git_credentials": {"username": "u", "token": "secret"},
        "schedule": None,
        "trigger_after_pipeline_id": "",
        "dbt_selector": "",
        "enabled": True,
    }
    defaults.update(overrides)
    return TransformationConfig(**defaults)


def _transformation_report(cfg: TransformationConfig) -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id=cfg.id,
        status="success",
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T00:01:00+00:00",
        models_total=8,
    )


def test_transformation_child_main_sends_report_over_pipe() -> None:
    """The dbt child re-applies config/telemetry and pipes the report back.

    No iceberg patch: dbt reaches the warehouse through DuckDB, not
    PyIceberg."""
    cfg = _make_transformation()
    report = _transformation_report(cfg)
    recv_conn, send_conn = multiprocessing.Pipe(duplex=False)

    with (
        patch("dlt_worker.run_isolation.config") as mock_config,
        patch("dlt_worker.run_isolation.iceberg_stream") as mock_stream,
        patch("dlt_worker.run_isolation.logging"),
        # Exercised in-process: the real os.setsid() would make the pytest
        # process itself a new session leader (and fail outright if a
        # previous in-process test already made it one).
        patch("dlt_worker.run_isolation.os.setsid"),
        # Nor may it replace pytest's own SIGTERM handling.
        patch("dlt_worker.run_isolation.signal.signal") as m_signal,
        patch(
            "dlt_worker.transformation_runner.run_transformation", return_value=report
        ) as m_run,
    ):
        _transformation_child_main(send_conn, cfg, {})

    assert m_signal.call_args.args[0] == signal.SIGTERM
    mock_config.load.assert_called_once_with()
    mock_stream.apply.assert_not_called()
    m_run.assert_called_once_with(cfg)
    assert recv_conn.recv() == report
    recv_conn.close()


def test_transformation_child_death_becomes_failed_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dbt child killed mid-build (here: config.load() exiting on missing
    env, standing in for an OOM kill) must surface as a failed run — the
    2026-08-10 failure mode, where an in-process build instead left 800 MB
    resident in a worker that kept running."""
    monkeypatch.setenv("CUSTOMER_SLUG", "")

    cfg = _make_transformation(pending_run_id="run-123")
    report = run_transformation_isolated(cfg)

    assert report.status == "failed"
    assert report.transformation_id == cfg.id
    assert report.run_id == "run-123"
    assert "died without reporting" in report.error_message
    assert "transformation run subprocess" in report.error_message


def test_hung_transformation_is_killed_at_the_wall_clock_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dbt build with no timeout of its own (a model querying the
    warehouse) must not wedge the poll loop forever."""
    monkeypatch.setattr(config, "TRANSFORMATION_RUN_TIMEOUT_SECONDS", 1)

    real_recv, real_send = multiprocessing.Pipe(duplex=False)
    proc = _HungProc()

    class _KeepAliveSend:
        def close(self) -> None:
            pass

    fake_ctx = type(
        "FakeCtx",
        (),
        {
            "Pipe": staticmethod(lambda duplex: (real_recv, _KeepAliveSend())),
            "Process": staticmethod(lambda **kwargs: proc),
        },
    )

    cfg = _make_transformation()
    with (
        patch(
            "dlt_worker.run_isolation.multiprocessing.get_context",
            return_value=fake_ctx,
        ),
        patch("dlt_worker.run_isolation.os.killpg", side_effect=ProcessLookupError),
    ):
        report = run_transformation_isolated(cfg)

    real_send.close()

    assert report.status == "failed"
    assert "wall-clock limit" in report.error_message
    assert proc.terminated is True


def test_poll_loop_imports_neither_dlt_nor_dbt() -> None:
    """The parent must not import the run engines.

    dlt costs ~115 MB resident and dbt another ~60 MB, and the poll loop
    uses neither — only children do. A stray module-level import in the
    parent's chain silently gives that memory back to nobody, so it is
    asserted rather than commented."""
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; import dlt_worker.main; "
                "print(sorted(m for m in ('dlt', 'dbt') if m in sys.modules))"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "[]", (
        f"parent imported run engines: {proc.stdout.strip()}"
    )


def _grandchild_target(conn: Any, pid_file: str, trace_context: Any) -> None:
    """A run child that starts a long-lived grandchild (as dbt is) and then
    hangs without reporting."""
    from dlt_worker.run_isolation import _child_setup_session

    _child_setup_session()
    grandchild = subprocess.Popen(["sleep", "300"])
    Path(pid_file).write_text(str(grandchild.pid))
    time.sleep(300)


def _gone(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(") ", 1)[1].startswith("Z")
    # /proc/<pid> can still exist for the open() but the process finishes
    # exiting before the read(), which surfaces as ESRCH rather than ENOENT
    # — either one means the process is gone.
    except (FileNotFoundError, ProcessLookupError):
        return True


def test_deadline_kills_the_runs_grandchildren(tmp_path: Path) -> None:
    """The dbt binary is a grandchild of the supervisor: killing only the
    run child would orphan it, still holding its memory."""
    pid_file = tmp_path / "grandchild.pid"

    def failed(started_at: Any, message: str) -> TransformationRunReport:
        return TransformationRunReport(
            transformation_id="t",
            status="failed",
            started_at="",
            completed_at="",
            error_message=message,
        )

    report = _supervise(
        _grandchild_target,
        str(pid_file),
        kind="transformation",
        label="t",
        timeout=5,
        failed=failed,
    )

    assert "wall-clock limit" in report.error_message
    pid = int(pid_file.read_text())
    for _ in range(50):
        if _gone(pid):
            break
        time.sleep(0.1)
    assert _gone(pid), f"grandchild {pid} outlived its run"


def _sigtermed_transformation_target(
    conn: Any, paths: tuple[str, str], trace_context: Any
) -> None:
    """A transformation child whose dbt runs until the deadline, as a build
    wedged on a query would. ``paths`` is (temp root, fake dbt binary)."""
    import tempfile

    from dlt_worker import transformation_runner
    from dlt_worker.run_isolation import _child_setup_session, _exit_on_sigterm

    _child_setup_session()
    _exit_on_sigterm()
    root, dbt = paths

    def clone(url: str, ref: str, username: str, token: str, dest: str) -> str:
        os.makedirs(dest)
        Path(dest, "dbt_project.yml").write_text("name: t\nprofile: t\n")
        return "abc123"

    with (
        patch.object(tempfile, "tempdir", root),
        patch.object(transformation_runner, "_DBT", dbt),
        patch.object(transformation_runner, "_clone_repo", clone),
    ):
        transformation_runner.run_transformation(
            TransformationConfig(
                id="t",
                name="t",
                repo_url="https://git/x.git",
                repo_ref="main",
                git_credentials={},
                schedule=None,
                trigger_after_pipeline_id="",
                dbt_selector="",
                enabled=True,
            )
        )


def test_deadline_kill_removes_the_transformation_temp_dir(tmp_path: Path) -> None:
    """The deadline's SIGTERM must still run the transformation's cleanup:
    the clone and DuckDB's spill would otherwise stay on the box."""
    root = tmp_path / "tmp"
    root.mkdir()
    marker = tmp_path / "run_dir"
    dbt = tmp_path / "dbt"
    # Records the run's temp dir (dbt's cwd), leaves spill in it, then hangs.
    dbt.write_text(
        f"#!/bin/sh\npwd > {marker}\nmkdir duckdb-temp\n"
        "echo spill > duckdb-temp/spill.tmp\nexec sleep 300\n"
    )
    dbt.chmod(0o755)

    def failed(started_at: Any, message: str) -> TransformationRunReport:
        return TransformationRunReport(
            transformation_id="t",
            status="failed",
            started_at="",
            completed_at="",
            error_message=message,
        )

    report = _supervise(
        _sigtermed_transformation_target,
        (str(root), str(dbt)),
        kind="transformation",
        label="t",
        timeout=5,
        failed=failed,
    )

    assert "wall-clock limit" in report.error_message
    assert marker.exists(), "dbt never started before the deadline"
    assert Path(marker.read_text().strip()).parent == root
    assert list(root.iterdir()) == []


# --- cancel: a workflow run's cancel stops the step's run ---


def _failed_transformation(started_at: Any, message: str) -> TransformationRunReport:
    return TransformationRunReport(
        transformation_id="t",
        status="failed",
        started_at="",
        completed_at="",
        error_message=message,
    )


def test_cancel_kills_the_runs_whole_process_group(tmp_path: Path) -> None:
    """A cancel mid-run stops the child and its grandchildren (dbt is one)
    long before the deadline, and the run ends cancelled, not failed."""
    pid_file = tmp_path / "grandchild.pid"
    cancel = threading.Event()

    def cancel_once_started() -> None:
        for _ in range(300):
            if pid_file.exists() and pid_file.read_text():
                break
            time.sleep(0.1)
        cancel.set()

    threading.Thread(target=cancel_once_started, daemon=True).start()
    started = time.monotonic()
    report = _supervise(
        _grandchild_target,
        str(pid_file),
        kind="transformation",
        label="t",
        timeout=600,
        failed=_failed_transformation,
        cancel=cancel,
    )

    assert time.monotonic() - started < 60
    assert report.status == "cancelled"
    assert report.error_message == "cancelled: its workflow run was cancelled"
    pid = int(pid_file.read_text())
    for _ in range(50):
        if _gone(pid):
            break
        time.sleep(0.1)
    assert _gone(pid), f"grandchild {pid} outlived its cancelled run"


def test_cancel_before_the_start_starts_nothing() -> None:
    cancel = threading.Event()
    cancel.set()
    with patch("dlt_worker.run_isolation.multiprocessing.get_context") as ctx:
        report = _supervise(
            _grandchild_target,
            "unused",
            kind="pipeline",
            label="p",
            timeout=5,
            failed=_failed_transformation,
            cancel=cancel,
        )
    ctx.assert_not_called()
    assert report.status == "cancelled"


def test_a_report_that_is_there_wins_over_a_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The run finished as the cancel came: its real outcome stands."""
    cancel = threading.Event()

    class _Conn:
        def poll(self, timeout: float | None = None) -> bool:
            cancel.set()
            return True

        def recv(self) -> TransformationRunReport:
            return _transformation_report(_make_transformation())

        def close(self) -> None:
            pass

    class _Send:
        def close(self) -> None:
            pass

    class _Proc:
        pid = 999_999_999
        exitcode = 0

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def start(self) -> None:
            pass

        def join(self, timeout: float | None = None) -> None:
            pass

    class _Ctx:
        Process = _Proc

        def Pipe(self, duplex: bool) -> tuple[_Conn, _Send]:
            return _Conn(), _Send()

    monkeypatch.setattr(
        "dlt_worker.run_isolation.multiprocessing.get_context", lambda _: _Ctx()
    )
    report = _supervise(
        _transformation_child_main,
        _make_transformation(),
        kind="transformation",
        label="t",
        timeout=5,
        failed=_failed_transformation,
        cancel=cancel,
    )
    assert report.status == "success"


def test_cancel_reaches_a_pipeline_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", True)
    cancel = threading.Event()
    seen: dict[str, Any] = {}

    def supervise(*args: Any, **kwargs: Any) -> PipelineRunReport:
        seen.update(kwargs)
        return _success_report(_make_config())

    with patch("dlt_worker.run_isolation._supervise", supervise):
        run_pipeline_isolated(_make_config(), cancel=cancel)
    assert seen["cancel"] is cancel


def test_in_process_pipeline_is_only_kept_from_starting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PIPELINE_SUBPROCESS=0 cannot be stopped midway; a cancel already set
    keeps it from starting at all."""
    monkeypatch.setattr(config, "PIPELINE_SUBPROCESS", False)
    cancel = threading.Event()
    cancel.set()
    with patch("dlt_worker.pipeline_runner.run_pipeline") as run:
        report = run_pipeline_isolated(_make_config(), cancel=cancel)
    run.assert_not_called()
    assert (report.pipeline_id, report.status) == ("p1", "cancelled")
