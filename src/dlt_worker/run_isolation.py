"""Subprocess-per-run isolation for pipeline and dbt transformation runs.

The worker is a long-lived poll loop, but a run leaves a large footprint
behind: Arrow buffers, dlt schema/state caches, fsspec connection pools,
DuckDB's buffer manager and the allocator's free lists can keep ~1 GB
resident long after the run finished. Python never returns that memory to
the OS — process exit does. So each run executes in a short-lived spawned
child process that sends its report back over a pipe and exits, releasing
everything.

Both kinds of run go through here, and for the same reason. dbt is the
second one to arrive: on 2026-08-10 an in-process ``dbt build`` over an
85M-row Iceberg table left 800 MB of anonymous memory in the worker — under
its own container limit, so never OOM-killed, simply held until someone
restarted the pod. The box spent 30 minutes in reclaim thrash and lost DNS.

The child inherits the environment but not module state (spawn starts a
fresh interpreter), so it re-applies config, logging and telemetry — and,
for a pipeline, the iceberg streaming patch — before running. The config —
credentials included — travels only through the pickled process arguments
and the report only through the pipe, both in-memory channels: never argv,
env, or disk.

A child that dies without reporting (kernel OOM kill, segfault) becomes a
*failed run report* instead of a dead worker: the poll loop, health server
and scheduler state survive, and the failure lands in run history with the
exit code. Previously an OOM during a big load killed the whole worker.

Because only children run dlt, its import is deferred to the child:
importing dlt costs ~115 MB of RSS, and the poll loop never needs it. A
parent that never imports it idles at ~35 MB instead of ~150 MB — memory
that on a 4 GB box is the difference between headroom and none. The cost
is that a broken dependency surfaces as a failed run rather than at
startup.

A run can also be stopped from outside: a workflow step passes a cancel
event, set when its workflow run is cancelled, and the supervisor stops the
run's whole process group as it does at the deadline (README "Cancel").

``PIPELINE_SUBPROCESS=0`` restores in-process execution for pipelines (the
rollback lever); such a run cannot be stopped midway, by the deadline or by
a cancel. A transformation always runs in a child: dbt is a
separate binary, so there is no in-process form to fall back to.
"""

from __future__ import annotations

import dataclasses
import logging
import multiprocessing
import os
import signal
import threading
import time
from collections.abc import Callable, Mapping
from contextlib import suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from dlt_worker import config, iceberg_stream, telemetry
from dlt_worker.api_client import (
    PipelineConfig,
    PipelineRunReport,
    SourceTest,
    SourceTestReport,
    TransformationConfig,
    TransformationRunReport,
)

if TYPE_CHECKING:
    from multiprocessing.connection import Connection

logger = logging.getLogger(__name__)


def _child_setup_session() -> None:
    """Make this child the leader of its own process group.

    A run child can start processes of its own — dbt is a separate binary —
    and the parent's deadline must be able to stop all of them at once:
    with the child's pid as the group id, killpg reaches the whole run.
    """
    os.setsid()


def _exit_on_sigterm() -> None:
    """Turn SIGTERM into SystemExit, so the run's ``finally`` blocks run.

    The default action ends the process on the spot, and a transformation's
    cleanup — stopping dbt, removing the clone and DuckDB's spill — lives in
    ``finally``. The deadline's SIGTERM reaches dbt too (same process
    group); what is left of it is stopped by that cleanup, well inside the
    parent's grace before SIGKILL.
    """

    def _raise(signum: int, frame: object) -> None:
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _raise)


def _child_setup(trace_context: Mapping[str, str]) -> None:
    """Re-apply the process-wide setup a spawned child starts without."""
    _child_setup_session()
    config.load()
    # Same re-own-the-root-logger dance as main._configure_logging: importing
    # dlt installs a WARNING-level root handler; force=True takes it back so
    # the child's INFO logs reach the container's stdout.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )
    # Module state doesn't survive spawn, so telemetry is set up from
    # scratch here too; the propagated context is what keeps the child's
    # spans in the parent's trace instead of starting a second one.
    telemetry.setup("run", config.CUSTOMER_SLUG)
    telemetry.attach_trace_context(trace_context)


def _child_main(
    conn: Connection, cfg: PipelineConfig, trace_context: Mapping[str, str]
) -> None:
    """Entry point of a spawned pipeline child: set up, run, send the report."""
    _child_setup(trace_context)
    if config.ICEBERG_LOAD_CHUNK_ROWS > 0:
        iceberg_stream.apply(
            config.ICEBERG_LOAD_CHUNK_ROWS,
            config.ICEBERG_LOAD_COMMIT_EVERY,
            config.ICEBERG_CREDENTIAL_REFRESH_SECONDS,
        )
    from dlt_worker.pipeline_runner import run_pipeline

    try:
        conn.send(run_pipeline(cfg))
        conn.close()
    finally:
        # Bounded, and last: the parent is blocked on the report above, so
        # nothing about a slow or dead collector may delay it.
        telemetry.flush()


def _transformation_child_main(
    conn: Connection, cfg: TransformationConfig, trace_context: Mapping[str, str]
) -> None:
    """Entry point of a spawned dbt child: set up, run, send the report.

    No iceberg patch here — dbt reaches the warehouse through DuckDB's own
    iceberg extension, not PyIceberg.
    """
    _child_setup(trace_context)
    _exit_on_sigterm()
    from dlt_worker.transformation_runner import run_transformation

    try:
        conn.send(run_transformation(cfg))
        conn.close()
    finally:
        telemetry.flush()


def _source_test_child_main(
    conn: Connection, test: SourceTest, trace_context: Mapping[str, str]
) -> None:
    """Entry point of a spawned probe child: set up, probe, send the report.

    No iceberg patch and no dlt import: a probe opens the source, reads a
    row and lands nothing.
    """
    _child_setup(trace_context)
    from dlt_worker.source_test import probe_source

    try:
        conn.send(probe_source(test))
        conn.close()
    finally:
        telemetry.flush()


def _stop_group(proc: Any) -> None:
    """SIGTERM the child's process group, SIGKILL it if it lingers.

    Falls back to the child alone if it never became a group leader (the
    deadline fired before its setsid ran).
    """
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        proc.terminate()
    proc.join(30)
    if proc.is_alive():
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            proc.kill()
        proc.join()
    _reap_group(proc.pid)


def _reap_group(pid: int) -> None:
    """SIGKILL whatever is left of a finished child's process group — a dbt
    binary whose parent was OOM-killed would otherwise run on unowned."""
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, signal.SIGKILL)


# The message of a run stopped by its workflow run's cancel.
CANCELLED_MESSAGE = "cancelled: its workflow run was cancelled"

# How often a supervisor with a cancel event looks at it while it waits for
# the child's report, in seconds.
_CANCEL_SLICE = 1.0


def _cancelled[Report: (PipelineRunReport, TransformationRunReport, SourceTestReport)](
    failed: Callable[[datetime, str], Report], started_at: datetime
) -> Report:
    report = failed(started_at, CANCELLED_MESSAGE)
    report.status = "cancelled"
    return report


def _wait_for_report(
    recv_conn: Connection, timeout: int, cancel: threading.Event | None
) -> str:
    """Wait for the child's report: "report" once one can be read, "timeout"
    at the deadline (``timeout`` seconds, none when <= 0), "cancelled" once
    ``cancel`` is set. A report that is there wins over both."""
    deadline = time.monotonic() + timeout if timeout > 0 else None
    while True:
        if deadline is None:
            wait = _CANCEL_SLICE if cancel is not None else None
        else:
            left = deadline - time.monotonic()
            wait = min(left, _CANCEL_SLICE) if cancel is not None else left
        if recv_conn.poll(max(wait, 0) if wait is not None else None):
            return "report"
        if cancel is not None and cancel.is_set():
            return "cancelled"
        if deadline is not None and time.monotonic() >= deadline:
            return "timeout"


def _supervise[Report: (PipelineRunReport, TransformationRunReport, SourceTestReport)](
    target: Callable[..., None],
    cfg: Any,
    *,
    kind: str,
    label: str,
    timeout: int,
    failed: Callable[[datetime, str], Report],
    cancel: threading.Event | None = None,
) -> Report:
    """Run one child to completion and return its report.

    ``kind`` names the workload in messages ("pipeline"/"transformation"),
    ``label`` names the individual config. ``failed`` builds the report for
    the two ways a child can fail to produce one itself: the deadline
    expiring, and dying without sending. ``cancel``, when given, stops the
    run once it is set: no child is started when it already is, and a
    running one is stopped with its whole process group (``_stop_group``)
    — the report is then ``failed``'s with status ``cancelled``.
    """
    started_at = datetime.now(UTC)
    if cancel is not None and cancel.is_set():
        return _cancelled(failed, started_at)

    # spawn, not fork: forking a process that holds the health-server thread
    # and live HTTP sessions is unsafe, and a forked child would start with
    # the parent's pages — the opposite of the point.
    ctx = multiprocessing.get_context("spawn")
    recv_conn, send_conn = ctx.Pipe(duplex=False)
    proc = ctx.Process(
        target=target,
        args=(send_conn, cfg, telemetry.current_trace_context()),
        name=f"{kind}-{label}",
    )
    proc.start()
    # Drop the parent's handle on the send end so recv() sees EOF (instead
    # of blocking forever) when the child dies without sending.
    send_conn.close()

    report: Report | None = None
    ended = "report"
    try:
        # A wall-clock deadline on the run: neither dlt sources nor a dbt
        # model's queries all enforce network timeouts, and a child wedged
        # in a read would block this recv() — and with it the whole poll
        # loop — forever.
        ended = _wait_for_report(recv_conn, timeout, cancel)
        if ended == "report":
            report = recv_conn.recv()
    except EOFError:
        # The child died without sending — distinct from a timeout: fall
        # through to the exit-code report below. (A dead child's EOF can
        # arrive before is_alive() flips, so EOF must never be treated as
        # a deadline expiry.)
        pass
    finally:
        recv_conn.close()

    if ended == "cancelled":
        # Its workflow run was cancelled: the same stop as at the deadline,
        # SIGTERM first, so a transformation's cleanup (dbt, the clone, the
        # spill) runs.
        telemetry.add_event("run.cancelled", {"dlt_worker.run.kind": kind})
        logger.warning(
            "%s %s: its workflow run was cancelled — stopping the run subprocess",
            kind.capitalize(),
            label,
        )
        _stop_group(proc)
        return _cancelled(failed, started_at)

    if ended == "timeout":
        # Deadline expired with the child still running: terminate, then
        # kill if it ignores SIGTERM (e.g. stuck in uninterruptible IO).
        telemetry.add_event("run.timeout", {"dlt_worker.run.timeout_seconds": timeout})
        logger.error(
            "%s %s: run exceeded the %ds wall-clock limit — killing the run subprocess",
            kind.capitalize(),
            label,
            timeout,
        )
        _stop_group(proc)
        return failed(
            started_at,
            f"{kind} run exceeded the {timeout}s wall-clock limit and was killed",
        )

    proc.join()
    # proc.pid is only None before start(), which already happened above.
    if proc.pid is not None:
        _reap_group(proc.pid)

    if report is not None:
        return report

    # The child died before reporting. A negative exitcode is the signal
    # number; SIGKILL here is almost always the kernel OOM killer.
    code = proc.exitcode
    if code is not None and code < 0:
        detail = f"killed by signal {-code}"
        if -code == signal.SIGKILL:
            detail += " (SIGKILL — likely out of memory)"
    else:
        detail = f"exit code {code}"
    # An OOM kill leaves nothing else behind — no report, no dlt log tail —
    # so the event carrying the exit code is the trace's only evidence.
    telemetry.add_event("run.subprocess_died", {"dlt_worker.run.exit_code": code or 0})
    logger.error(
        "%s %s: run subprocess died without reporting (%s)",
        kind.capitalize(),
        label,
        detail,
    )
    return failed(started_at, f"{kind} run subprocess died without reporting: {detail}")


def run_pipeline_isolated(
    cfg: PipelineConfig, cancel: threading.Event | None = None
) -> PipelineRunReport:
    """Run one pipeline in a short-lived child process and return its report.

    ``cancel``, when set, stops the run (``_supervise``): its report then has
    status ``cancelled``. Falls back to in-process execution when
    PIPELINE_SUBPROCESS is disabled — which a cancel cannot stop midway; it
    is only kept from starting.
    """
    if not config.PIPELINE_SUBPROCESS:
        if cancel is not None and cancel.is_set():
            return _cancelled(
                lambda started_at, message: PipelineRunReport(
                    pipeline_id=cfg.id,
                    status="failed",
                    started_at=started_at.isoformat(),
                    completed_at=datetime.now(UTC).isoformat(),
                    error_message=message,
                ),
                datetime.now(UTC),
            )
        from dlt_worker.pipeline_runner import run_pipeline

        return run_pipeline(cfg)

    def failed(started_at: datetime, message: str) -> PipelineRunReport:
        return PipelineRunReport(
            pipeline_id=cfg.id,
            status="failed",
            started_at=started_at.isoformat(),
            completed_at=datetime.now(UTC).isoformat(),
            error_message=message,
        )

    return _supervise(
        _child_main,
        cfg,
        kind="pipeline",
        label=cfg.name,
        timeout=config.PIPELINE_RUN_TIMEOUT_SECONDS,
        failed=failed,
        cancel=cancel,
    )


def run_source_test_isolated(test: SourceTest) -> SourceTestReport:
    """Probe one source in a short-lived child and return its report.

    Isolated for the usual reason (a DuckDB ATTACH or a SQLAlchemy engine
    leaves memory behind) and one of its own: a probe opens exactly the
    connections a wrong config makes hang, and the deadline here is what
    keeps a hung connect from stopping every schedule on the box.
    """
    if not config.SOURCE_TEST_SUBPROCESS:
        from dlt_worker.source_test import probe_source

        return probe_source(test)

    def failed(started_at: datetime, message: str) -> SourceTestReport:
        return SourceTestReport(id=test.id, status="failed", message=message)

    return _supervise(
        _source_test_child_main,
        test,
        kind="source test",
        label=test.id,
        timeout=config.SOURCE_TEST_TIMEOUT_SECONDS,
        failed=failed,
    )


def run_transformation_isolated(
    cfg: TransformationConfig, cancel: threading.Event | None = None
) -> TransformationRunReport:
    """Run one dbt transformation in a short-lived child and return its report.

    ``cancel`` as for ``run_pipeline_isolated``. In pod mode the run's Job is
    deleted however the run ends, a cancel included: that is what stops dbt
    in its pod.
    """

    def failed(started_at: datetime, message: str) -> TransformationRunReport:
        return TransformationRunReport(
            transformation_id=cfg.id,
            status="failed",
            started_at=started_at.isoformat(),
            completed_at=datetime.now(UTC).isoformat(),
            error_message=message,
            run_id=cfg.pending_run_id,
        )

    if config.DBT_RUN_MODE != "pod":
        return _supervise(
            _transformation_child_main,
            cfg,
            kind="transformation",
            label=cfg.name,
            timeout=config.TRANSFORMATION_RUN_TIMEOUT_SECONDS,
            failed=failed,
            cancel=cancel,
        )

    # The child creates the run's Job; the parent deletes it, however the
    # child ends: the pod's catalog token works until the pod is gone.
    from dlt_worker import dbt_job

    # Runs are one after another, so any run Job now is a leftover: one whose
    # delete failed, or whose create landed after it. That holds while one
    # worker runs (the StatefulSet has one replica); a second would delete
    # the first one's runs.
    try:
        dbt_job.delete_leftovers()
    except Exception:
        logger.exception("Could not delete leftover dbt run Jobs")
    cfg = dataclasses.replace(cfg, dbt_job_name=dbt_job.new_job_name())
    try:
        return _supervise(
            _transformation_child_main,
            cfg,
            kind="transformation",
            label=cfg.name,
            timeout=config.TRANSFORMATION_RUN_TIMEOUT_SECONDS,
            failed=failed,
            cancel=cancel,
        )
    finally:
        try:
            dbt_job.delete_job(cfg.dbt_job_name)
        except Exception:
            # The Job's deadline and the next start's cleanup are the backstop.
            logger.exception("Could not delete the run's Job %s", cfg.dbt_job_name)
