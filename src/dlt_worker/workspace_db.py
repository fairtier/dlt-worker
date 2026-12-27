"""Local-first run recording into a workspace database.

Run history must survive the FairTier API being unreachable: every run is
recorded in the local Postgres (``WORKSPACE_DB_URL``) first, and the
report to the API becomes best-effort.

Which database that is, is a deployment choice. Where the API is remote it
is a standalone store and the reported row is what the Console reads. Where
the API is local it can be the API's own database, and then both writes land
on ONE row — the run is recorded under an id, and the report carries that
same id for the API to upsert on.

The schema is owned by the box deployment (its migrations job); the worker
never runs migrations and writes with explicit column lists only, so
additive schema changes cannot break an older worker. Every write is
fail-safe: a database error is logged loudly and swallowed — local
recording must never skip or fail a run (degraded = central-only
reporting, the pre-0.4.0 behavior). A run's end write says whether it
landed (``ReportResult``), so a final report kept in the worker's outbox
(``report_outbox``) is written again until it does. ``WORKSPACE_DB_URL``
unset = feature off entirely.
"""

from __future__ import annotations

import enum
import logging
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from typing import Any, LiteralString, NamedTuple

import psycopg
from opentelemetry.trace import SpanKind
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.types.json import Jsonb

from dlt_worker import config, telemetry
from dlt_worker.api_client import (
    PipelineRunReport,
    ReportResult,
    RunWarning,
    TransformationRunReport,
    WorkflowRunReport,
    WorkflowStepRunReport,
    run_warnings_json,
)

logger = logging.getLogger(__name__)

_CONNECT_TIMEOUT_SECONDS = 10

# Operations already logged as writing without a column the database lacks.
_missing_column_logged: set[str] = set()


def _log_missing_column_once(operation: str) -> None:
    """Once per operation per process: the database's schema is older than
    this worker (a workspace-api migration has not landed yet)."""
    if operation in _missing_column_logged:
        return
    _missing_column_logged.add(operation)
    logger.warning(
        "Workspace DB has no column this worker writes (%s); writing without it"
        " until the workspace-api migration lands",
        operation,
    )


# A run row that has finished, as workspace-api judges it (its
# postgres.finishedRun): success, failed or cancelled (a step run its
# workflow run's cancel stopped, workspace-api migration 000031; neither
# runs table has a status CHECK). The worker's start writes — the
# only writes that set a run to running — never land on such a row, so a
# retried or late start cannot reopen a finished run, as a late "running"
# report to the API cannot (workspace-api 0.86.0). An end write still lands
# over one, as a final report does there: the real outcome corrects a sweep's
# "worker restarted mid-run" guess. Appended to a column reference
# (``pipeline_runs.`` + this).
_FINISHED: LiteralString = "status IN ('success', 'failed', 'cancelled')"


class StartResult(enum.Enum):
    """How a run's start write ended."""

    RECORDED = "recorded"
    # The row is there and has finished: nothing was written.
    FINISHED = "finished"
    # A database error (logged and swallowed, like every write).
    FAILED = "failed"


class RunLookup(enum.Enum):
    """A finished-run read that found no report."""

    # No row with that id, or a pending one: the run has not started here.
    NOT_FINISHED = "not_finished"
    # A running row: this worker started the run and never recorded its end
    # (a crash, or a final report that never landed and was dropped from the
    # outbox). Runs execute synchronously inside a tick, one worker per
    # database, so no live run is behind it: an orphan for the startup claim
    # or the stale-run sweep, which fail it and report that. Never run again.
    STARTED = "started"
    # A database error (logged): whether it finished is not known.
    UNREADABLE = "unreadable"


def _start_result(rowcount: int | None) -> StartResult:
    if rowcount is None:
        return StartResult.FAILED
    # The upsert inserts or updates exactly one row unless its conflict WHERE
    # refused the update: the row exists and has finished.
    return StartResult.RECORDED if rowcount else StartResult.FINISHED


def from_env() -> WorkspaceRecorder | None:
    """Build a recorder from config, or None when the feature is off."""
    if not config.WORKSPACE_DB_URL:
        return None
    return WorkspaceRecorder(config.WORKSPACE_DB_URL, config.WORKSPACE_DB_PG_PARAMS)


def _with_env_fallback(dsn: str, env_params: Mapping[str, str]) -> str:
    """The DSN with the PG* parameters it leaves out, as libpq's env lookup did.

    config.load() takes the PG* variables out of the environment so that no
    user connection inherits them; this gives the worker's own connection
    the same fallback libpq would have read from them. A DSN that does not
    parse is returned as it is: connecting then fails and is logged like any
    error.
    """
    if not env_params:
        return dsn
    try:
        given = {k for k, v in conninfo_to_dict(dsn).items() if v not in (None, "")}
        missing = {k: v for k, v in env_params.items() if k not in given}
        return make_conninfo(dsn, **missing) if missing else dsn
    except psycopg.Error:
        return dsn


def _timestamp(value: str) -> datetime | None:
    """Parse a report's ISO timestamp; empty string means NULL."""
    if not value:
        return None
    return datetime.fromisoformat(value)


class WorkflowCancels(NamedTuple):
    """The cancels the startup claim acts on, read once
    (``WorkspaceRecorder.workflow_cancels``): the ``running`` workflow runs
    whose cancel was asked for, and the pipeline and transformation runs
    their ``running`` steps made. Both claims take this one reading, so a
    cancel that lands while they run changes neither: the run, its step and
    the step's run all end the same way."""

    runs: frozenset[str] = frozenset()
    step_runs: frozenset[str] = frozenset()


NO_CANCELS = WorkflowCancels()


class WorkspaceRecorder:
    """Writes run rows to the workspace database, one connection per write.

    Runs are minutes apart at most, so a short-lived connection per
    statement beats keeping (and re-establishing) a long-lived one.
    """

    def __init__(self, dsn: str, env_params: Mapping[str, str] | None = None) -> None:
        self._dsn = _with_env_fallback(dsn, env_params or {})

    def _connect(self) -> psycopg.Connection[Any]:
        # The explicit timeout wins over PGCONNECT_TIMEOUT, as it did when
        # libpq read the variable itself.
        return psycopg.connect(
            self._dsn, autocommit=True, connect_timeout=_CONNECT_TIMEOUT_SECONDS
        )

    def _execute(
        self,
        query: LiteralString,
        params: tuple[Any, ...],
        desc: str,
        operation: str,
        without_new_column: tuple[LiteralString, tuple[Any, ...]] | None = None,
    ) -> int | None:
        """Run one statement; returns the affected row count, None on error
        (``_write`` for what kind of error).

        ``desc`` identifies the individual write for the log (it carries the
        run id); ``operation`` is its low-cardinality kind, for the span and
        the metric. ``without_new_column`` is the same write without a column
        a newer workspace-api migration adds: a worker can run against a
        database that has not got it yet, and the run row must still land.
        """
        result = self._write(query, params, desc, operation, without_new_column)
        return result if isinstance(result, int) else None

    def _write(
        self,
        query: LiteralString,
        params: tuple[Any, ...],
        desc: str,
        operation: str,
        without_new_column: tuple[LiteralString, tuple[Any, ...]] | None = None,
    ) -> int | Exception:
        """``_execute``, returning the error instead of None."""
        if without_new_column is not None:
            try:
                return self._execute_once(query, params, desc, operation, retry=True)
            except psycopg.errors.UndefinedColumn:
                _log_missing_column_once(operation)
                return self._write(*without_new_column, desc, operation)
        return self._execute_once(query, params, desc, operation, retry=False)

    def _end_write(
        self,
        query: LiteralString,
        params: tuple[Any, ...],
        desc: str,
        operation: str,
        without_new_column: tuple[LiteralString, tuple[Any, ...]] | None = None,
    ) -> ReportResult:
        """A run's end write, as the outbox's retry decision: WRITTEN is
        DELIVERED; a row the database refuses for its content (a constraint
        or a value, SQLSTATE classes 23 and 22 — the pipeline row is gone,
        say) is REJECTED and fails the same way every time; anything else
        (no connection, a timeout) is TRANSIENT."""
        result = self._write(query, params, desc, operation, without_new_column)
        if isinstance(result, int):
            return ReportResult.DELIVERED
        if isinstance(result, (psycopg.IntegrityError, psycopg.DataError)):
            return ReportResult.REJECTED
        return ReportResult.TRANSIENT

    def _execute_once(
        self,
        query: LiteralString,
        params: tuple[Any, ...],
        desc: str,
        operation: str,
        *,
        retry: bool,
    ) -> int | Exception:
        with telemetry.tracer.start_as_current_span(
            "dlt_worker.workspace_db.write",
            kind=SpanKind.CLIENT,
            attributes={
                "db.system": "postgresql",
                telemetry.ATTR_DB_OPERATION: operation,
            },
            record_exception=False,
            set_status_on_exception=False,
        ) as span:
            try:
                with self._connect() as conn:
                    rowcount = conn.execute(query, params).rowcount
            except Exception as exc:
                if retry and isinstance(exc, psycopg.errors.UndefinedColumn):
                    # The caller writes again without the column.
                    raise
                # Type only: a psycopg error quotes the failing statement,
                # and these statements carry run parameters.
                span.set_status(telemetry.error_status(type(exc).__name__))
                telemetry.workspace_db_operations.add(
                    1,
                    {
                        telemetry.ATTR_DB_OPERATION: operation,
                        telemetry.ATTR_OUTCOME: "error",
                    },
                )
                logger.exception(
                    "Workspace DB write failed (%s) — this run is only recorded"
                    " centrally",
                    desc,
                )
                return exc
            telemetry.workspace_db_operations.add(
                1,
                {
                    telemetry.ATTR_DB_OPERATION: operation,
                    telemetry.ATTR_OUTCOME: "ok",
                },
            )
            return rowcount

    def record_pipeline_run_start(
        self, run_id: str, pipeline_id: str, started_at: datetime
    ) -> StartResult:
        # Upsert: a Run-now id retried after a crash reuses its row — reset
        # the outcome columns so the row reads as a fresh attempt. Only while
        # the row has not finished (_FINISHED): a retried or late start of
        # a run already success/failed changes nothing (StartResult.FINISHED).
        #
        # Reset to the column DEFAULT, not NULL: rows_loaded and
        # error_message are NOT NULL in both schemas, so writing NULL fails
        # the whole statement with SQLSTATE 23502 — and _execute swallows
        # it, so the run would silently go unrecorded. completed_at is
        # nullable and genuinely means "not finished", so it stays NULL.
        # warnings too: a retried row must not show the last attempt's
        # warnings while it runs (or, if the end write is lost, after).
        rowcount = self._execute(
            """
            INSERT INTO pipeline_runs (id, pipeline_id, status, started_at)
            VALUES (%s, %s, 'running', %s)
            ON CONFLICT (id) DO UPDATE SET
                status = 'running',
                started_at = EXCLUDED.started_at,
                completed_at = NULL,
                rows_loaded = DEFAULT,
                error_message = DEFAULT,
                warnings = DEFAULT
             WHERE NOT pipeline_runs."""
            + _FINISHED,
            (run_id, pipeline_id, started_at),
            desc=f"pipeline run start {run_id}",
            operation="pipeline_run_start",
            without_new_column=(
                """
                INSERT INTO pipeline_runs (id, pipeline_id, status, started_at)
                VALUES (%s, %s, 'running', %s)
                ON CONFLICT (id) DO UPDATE SET
                    status = 'running',
                    started_at = EXCLUDED.started_at,
                    completed_at = NULL,
                    rows_loaded = DEFAULT,
                    error_message = DEFAULT
                 WHERE NOT pipeline_runs."""
                + _FINISHED,
                (run_id, pipeline_id, started_at),
            ),
        )
        return _start_result(rowcount)

    def record_pipeline_run_end(
        self, run_id: str, report: PipelineRunReport
    ) -> ReportResult:
        # Upsert, not UPDATE: if the start write failed (db blip), the end
        # write alone still leaves a complete row behind. started_at too: a
        # start refused over a finished row (StartResult.FINISHED) left the
        # last attempt's start there, and this report carries this run's.
        values = (
            run_id,
            report.pipeline_id,
            report.status,
            _timestamp(report.started_at),
            _timestamp(report.completed_at),
            report.rows_loaded,
            report.error_message,
        )
        # warnings is always written, [] included: a retried Run-now id
        # reuses its row, and must not keep the last attempt's warnings.
        warnings = Jsonb(run_warnings_json(report.warnings))
        return self._end_write(
            """
            INSERT INTO pipeline_runs
                (id, pipeline_id, status, started_at, completed_at,
                 rows_loaded, error_message, warnings)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                status = EXCLUDED.status,
                started_at = COALESCE(EXCLUDED.started_at, pipeline_runs.started_at),
                completed_at = EXCLUDED.completed_at,
                rows_loaded = EXCLUDED.rows_loaded,
                error_message = EXCLUDED.error_message,
                warnings = EXCLUDED.warnings
            """,
            (*values, warnings),
            desc=f"pipeline run end {run_id}",
            operation="pipeline_run_end",
            without_new_column=(
                """
                INSERT INTO pipeline_runs
                    (id, pipeline_id, status, started_at, completed_at,
                     rows_loaded, error_message)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    status = EXCLUDED.status,
                    started_at = COALESCE(
                        EXCLUDED.started_at, pipeline_runs.started_at
                    ),
                    completed_at = EXCLUDED.completed_at,
                    rows_loaded = EXCLUDED.rows_loaded,
                    error_message = EXCLUDED.error_message
                """,
                values,
            ),
        )

    def record_transformation_run_start(
        self, run_id: str, transformation_id: str, started_at: datetime
    ) -> StartResult:
        # As record_pipeline_run_start: a finished row is never reopened.
        rowcount = self._execute(
            """
            INSERT INTO transformation_runs
                (id, transformation_id, status, started_at)
            VALUES (%s, %s, 'running', %s)
            ON CONFLICT (id) DO UPDATE SET
                status = 'running',
                started_at = EXCLUDED.started_at,
                completed_at = NULL,
                commit_sha = DEFAULT,
                models_total = DEFAULT,
                models_failed = DEFAULT,
                tests_total = DEFAULT,
                tests_failed = DEFAULT,
                model_results = DEFAULT,
                error_message = DEFAULT
             WHERE NOT transformation_runs."""
            + _FINISHED,
            (run_id, transformation_id, started_at),
            desc=f"transformation run start {run_id}",
            operation="transformation_run_start",
        )
        return _start_result(rowcount)

    def record_transformation_run_end(
        self, run_id: str, report: TransformationRunReport
    ) -> ReportResult:
        # model_results is a JSON string already. NULLIF keeps an empty
        # report out of the jsonb cast, and COALESCE turns that back into
        # an empty array — the column is NOT NULL, and a run that produced
        # no per-node results (a clone or profile failure, where the report
        # defaults to "") is exactly when this path is taken.
        return self._end_write(
            """
            INSERT INTO transformation_runs
                (id, transformation_id, status, started_at, completed_at,
                 commit_sha, models_total, models_failed, tests_total,
                 tests_failed, model_results, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    COALESCE(NULLIF(%s, '')::jsonb, '[]'::jsonb), %s)
            ON CONFLICT (id) DO UPDATE SET
                status = EXCLUDED.status,
                started_at = COALESCE(
                    EXCLUDED.started_at, transformation_runs.started_at
                ),
                completed_at = EXCLUDED.completed_at,
                commit_sha = EXCLUDED.commit_sha,
                models_total = EXCLUDED.models_total,
                models_failed = EXCLUDED.models_failed,
                tests_total = EXCLUDED.tests_total,
                tests_failed = EXCLUDED.tests_failed,
                model_results = EXCLUDED.model_results,
                error_message = EXCLUDED.error_message
            """,
            (
                run_id,
                report.transformation_id,
                report.status,
                _timestamp(report.started_at),
                _timestamp(report.completed_at),
                report.commit_sha,
                report.models_total,
                report.models_failed,
                report.tests_total,
                report.tests_failed,
                report.model_results,
                report.error_message,
            ),
            desc=f"transformation run end {run_id}",
            operation="transformation_run_end",
        )

    def finished_pipeline_run(
        self, run_id: str, dlt_name: str = ""
    ) -> PipelineRunReport | RunLookup:
        """The final report of a pipeline run whose row has finished
        (``_FINISHED``), rebuilt from that row; STARTED for a running row,
        NOT_FINISHED for none (or a pending one), UNREADABLE on a database
        error (logged).

        For a served run id the outbox holds no report of: when it has
        finished here, the worker sends this to workspace-api instead of
        running the run a second time (``main._finished_here``).
        ``dlt_name`` is not stored in the row; the caller passes the
        definition's. ``warnings`` is read through
        ``to_jsonb`` so a database without that column (a workspace-api
        migration behind) reads as no warnings.
        """
        row = self._read_one(
            """
            SELECT r.pipeline_id::text, r.status, r.started_at, r.completed_at,
                   r.rows_loaded, r.error_message,
                   COALESCE(to_jsonb(r) -> 'warnings', '[]'::jsonb)
              FROM pipeline_runs r
             WHERE r.id = %s AND (r.status = 'running' OR r."""
            + _FINISHED
            + ")",
            (run_id,),
            f"pipeline run {run_id}",
        )
        if not isinstance(row, tuple):
            return row
        pipeline_id, status, started_at, completed_at, rows, error, warnings = row
        if status == "running":
            return RunLookup.STARTED
        return PipelineRunReport(
            pipeline_id=pipeline_id,
            status=status,
            started_at=_iso(started_at),
            completed_at=_iso(completed_at),
            rows_loaded=rows,
            error_message=error,
            run_id=run_id,
            warnings=_run_warnings(warnings),
            dlt_name=dlt_name,
        )

    def finished_transformation_run(
        self, run_id: str
    ) -> TransformationRunReport | RunLookup:
        """As ``finished_pipeline_run``, for a transformation run."""
        row = self._read_one(
            """
            SELECT transformation_id::text, status, started_at, completed_at,
                   commit_sha, models_total, models_failed, tests_total,
                   tests_failed, model_results::text, error_message
              FROM transformation_runs
             WHERE id = %s AND (status = 'running' OR transformation_runs."""
            + _FINISHED
            + ")",
            (run_id,),
            f"transformation run {run_id}",
        )
        if not isinstance(row, tuple):
            return row
        if row[1] == "running":
            return RunLookup.STARTED
        return TransformationRunReport(
            transformation_id=row[0],
            status=row[1],
            started_at=_iso(row[2]),
            completed_at=_iso(row[3]),
            commit_sha=row[4],
            models_total=row[5],
            models_failed=row[6],
            tests_total=row[7],
            tests_failed=row[8],
            model_results=row[9],
            error_message=row[10],
            run_id=run_id,
        )

    def _read_one(
        self, query: LiteralString, params: tuple[Any, ...], desc: str
    ) -> tuple[Any, ...] | RunLookup:
        """The one row, NOT_FINISHED when there is none, UNREADABLE
        when the read fails (logged)."""
        try:
            with self._connect() as conn:
                row = conn.execute(query, params).fetchone()
        except Exception:
            logger.warning(
                "Workspace DB: could not read the finished %s", desc, exc_info=True
            )
            return RunLookup.UNREADABLE
        return tuple(row) if row is not None else RunLookup.NOT_FINISHED

    def finalize_stale_runs(
        self, exclude: Collection[str] = ()
    ) -> tuple[list[PipelineRunReport], list[TransformationRunReport]]:
        """Fail orphaned ``running`` rows older than 2 hours (periodic), and
        return each as the final report that says so.

        The central stuck-run sweep cannot see this database, so the worker
        finalizes its own orphans: all of them at startup
        (``claim_orphaned_runs``, no age margin — nothing can be in flight
        then), and these, older than 2 hours, between ticks — a backstop for
        a startup claim that could not reach the database. The caller reports
        the returned rows as it does the startup claim's, so the API raises
        its usual failure notification for them too: failed here in SQL
        alone, they would fail in silence, before the API's own sweep could
        see them.

        ``exclude`` is the run ids whose real final report the worker still
        holds (``report_outbox``): their outcome is known and on its way, so
        "worker restarted mid-run" would be a false guess.

        The 2-hour age is NOT a bound on how long a run may take: a pipeline
        run row stays ``running`` across all its attempts, each up to
        ``PIPELINE_RUN_TIMEOUT_SECONDS`` (6 h by default), so a live row can
        be far older. What keeps the sweep off live runs is that no live run
        can exist when it fires:

        * this worker runs everything synchronously inside a poll tick, and
          the sweep runs only between ticks (``main.run``);
        * there is one worker process per workspace database — the chart is
          a single-replica StatefulSet, so a new pod starts only after the
          old one is gone, and a run's subprocess (its own session, but the
          same container PID namespace, with the worker as PID 1) dies with
          the container that started it.

        So every ``running`` row the sweep sees is an orphan, and the age is
        only a margin against those invariants being broken (a second
        worker pointed at the same database, a force-deleted pod). If they
        are, a live row older than 2 hours reads ``failed`` until its run's
        end write — an upsert of the real status — overwrites it.

        A database error is logged and swallowed: ``([], [])``.
        """
        return self._fail_running(
            exclude,
            older_than="2 hours",
            failure_log=(
                "Workspace DB: the stale-run sweep could not fail the runs "
                "left running — retrying at the next sweep"
            ),
            done_log="Finalized %d orphaned %s row(s) from a previous worker",
        )

    def claim_orphaned_runs(
        self, exclude: Collection[str], cancels: WorkflowCancels
    ) -> tuple[list[PipelineRunReport], list[TransformationRunReport]]:
        """At startup: fail EVERY ``running`` pipeline/transformation row,
        and return each as the final report that says so.

        Startup only (``main._finalize_orphaned_runs``). No age margin, unlike
        ``finalize_stale_runs``: a worker that has just started has nothing
        in flight, and by the invariants spelled out there (one worker per
        database, runs execute synchronously inside a tick, a run's
        subprocess dies with the container) neither has anyone else, so
        every ``running`` row is an orphan of the previous worker. Leaving
        it ``running`` for the 2 h margin is not harmless: the API's
        ``TriggerPipeline`` answers Run now with the oldest pending-or-
        running run, so a dead row swallows every Run now until it is
        failed, and the Console shows the dead run as running. ``exclude``
        as for ``finalize_stale_runs``: a run whose real report the worker
        kept is not dead, only undelivered.

        One ``UPDATE ... RETURNING`` per table, so the claim is atomic: a
        row the API's stuck-run sweep failed first is no longer ``running``
        and is not returned (no second report, so no second notification),
        and the API's sweep cannot fail a row claimed here. The SQL is the
        record; the returned reports exist so the caller sends them through
        ``ReportPipelineRun``/``ReportTransformationRun`` — for the central
        row (where this database is a standalone store) and the API's usual
        failure notification. They carry the row's own columns back,
        because the API's update overwrites them.

        A run subprocess that survived its worker is impossible on a box
        (it dies with the container), so it is not coded around. Were the
        invariants broken anyway, the live run's end write — an upsert of
        the real status — overwrites ``failed``, as with the periodic sweep.

        A database error is logged and swallowed: ``([], [])``, and the
        periodic sweep fails the rows once they are 2 hours old.

        The rows in ``cancels.step_runs`` (``workflow_cancels``, read once
        for this claim and ``orphaned_workflow_runs``) end ``cancelled``.
        """
        return self._fail_running(
            exclude,
            older_than=None,
            cancelled=cancels.step_runs,
            failure_log=(
                "Workspace DB: could not fail the runs a previous worker left "
                "running — the periodic stale-run sweep will, after 2 hours"
            ),
            done_log="Failed %d %s row(s) a previous worker left running",
        )

    def _fail_running(
        self,
        exclude: Collection[str],
        *,
        older_than: str | None,
        failure_log: str,
        done_log: str,
        cancelled: Collection[str] = (),
    ) -> tuple[list[PipelineRunReport], list[TransformationRunReport]]:
        """Fail the ``running`` rows (started before ``older_than`` ago, when
        given; never those in ``exclude``) and return them as reports.

        The rows in ``cancelled`` (``WorkflowCancels.step_runs``) are ended
        ``cancelled`` instead: the step they ran for was being cancelled, so
        the run and its step agree, and nothing announces it."""
        skip = sorted(exclude)
        stop = sorted(cancelled)
        params = (
            stop,
            stop,
            _ORPHANED_CANCELLED,
            _ORPHANED,
            older_than,
            older_than,
            skip,
        )
        try:
            with self._connect() as conn:
                pipeline_rows = conn.execute(
                    """
                    UPDATE pipeline_runs
                       SET status = CASE WHEN id::text = ANY(%s::text[])
                                         THEN 'cancelled' ELSE 'failed' END,
                           completed_at = now(),
                           error_message = CASE WHEN id::text = ANY(%s::text[])
                                                THEN %s ELSE %s END
                     WHERE status = 'running'
                       AND (%s::interval IS NULL
                            OR started_at < now() - %s::interval)
                       AND id::text <> ALL(%s::text[])
                    RETURNING id::text, pipeline_id::text, started_at,
                              completed_at, rows_loaded, status, error_message
                    """,
                    params,
                ).fetchall()
                transformation_rows = conn.execute(
                    """
                    UPDATE transformation_runs
                       SET status = CASE WHEN id::text = ANY(%s::text[])
                                         THEN 'cancelled' ELSE 'failed' END,
                           completed_at = now(),
                           error_message = CASE WHEN id::text = ANY(%s::text[])
                                                THEN %s ELSE %s END
                     WHERE status = 'running'
                       AND (%s::interval IS NULL
                            OR started_at < now() - %s::interval)
                       AND id::text <> ALL(%s::text[])
                    RETURNING id::text, transformation_id::text, started_at,
                              completed_at, commit_sha, models_total,
                              models_failed, tests_total, tests_failed,
                              model_results::text, status, error_message
                    """,
                    params,
                ).fetchall()
        except Exception:
            logger.warning(failure_log, exc_info=True)
            return [], []
        pipelines = [
            PipelineRunReport(
                pipeline_id=pipeline_id,
                status=status,
                started_at=_iso(started_at),
                completed_at=_iso(completed_at),
                rows_loaded=rows_loaded,
                error_message=error,
                run_id=run_id,
            )
            for (
                run_id,
                pipeline_id,
                started_at,
                completed_at,
                rows_loaded,
                status,
                error,
            ) in pipeline_rows
        ]
        transformations = [
            TransformationRunReport(
                transformation_id=row[1],
                status=row[10],
                started_at=_iso(row[2]),
                completed_at=_iso(row[3]),
                commit_sha=row[4],
                models_total=row[5],
                models_failed=row[6],
                tests_total=row[7],
                tests_failed=row[8],
                model_results=row[9],
                error_message=row[11],
                run_id=row[0],
            )
            for row in transformation_rows
        ]
        for table, count in (
            ("pipeline_runs", len(pipelines)),
            ("transformation_runs", len(transformations)),
        ):
            if count:
                logger.warning(done_log, count, table)
        return pipelines, transformations

    def _workflow_tables_present(self) -> bool:
        """Whether this database has the workflow tables at all.

        They exist only where WORKSPACE_DB_URL is the workspace-api's own
        database (and only from its 000006 migration on); a standalone store
        has pipeline_runs/transformation_runs and nothing else. Asking first
        keeps the startup orphan check from logging a failed SELECT.
        """
        try:
            with self._connect() as conn:
                row = conn.execute(
                    "SELECT to_regclass('workflow_runs') IS NOT NULL"
                    " AND to_regclass('workflow_step_runs') IS NOT NULL",
                    (),
                ).fetchone()
        except Exception:
            logger.warning(
                "Workspace DB: could not check for workflow tables — leaving "
                "orphaned workflow runs to the API's stuck-run sweep",
                exc_info=True,
            )
            return False
        return bool(row and row[0])

    def workflow_cancels(self, exclude: Collection[str] = ()) -> WorkflowCancels:
        """The ``running`` workflow runs whose cancel was asked for
        (``workflow_runs.cancel_requested_at``, workspace-api migration
        000031), and the pipeline and transformation runs their ``running``
        steps made — but runs of a workflow run in ``exclude``. One query,
        read once at startup and handed to both ``claim_orphaned_runs`` and
        ``orphaned_workflow_runs``: two readings could straddle a cancel and
        end a step cancelled while its run is failed.

        Also the ``running`` pipeline and transformation runs carrying a
        ``cancel_requested_at`` of their own (workspace-api migration
        000033): the API's stuck-run sweep ended their workflow run
        ``cancelled`` for an unheeded cancel and left the step's run
        ``running`` with the request, so an orphan of it ends ``cancelled``
        too, never as an announced failure.

        The worker that ran them stopped before it acted on the cancel, and
        stopped is what was asked for. None without the workflow tables or
        the column (read through ``to_jsonb``, so an older schema simply has
        no cancel), or on a database error (logged: they are then failed, as
        before cancel existed, the run and its step's run alike).
        """
        if not self._workflow_tables_present():
            return NO_CANCELS
        try:
            with self._connect() as conn:
                rows = conn.execute(
                    """
                    SELECT r.id::text,
                           COALESCE(s.pipeline_run_id::text,
                                    s.transformation_run_id::text)
                      FROM workflow_runs r
                      LEFT JOIN workflow_step_runs s
                        ON s.workflow_run_id = r.id AND s.status = 'running'
                     WHERE r.status = 'running'
                       AND COALESCE(to_jsonb(r) ->> 'cancel_requested_at', '')
                           <> ''
                       AND r.id::text <> ALL(%s::text[])
                    UNION ALL
                    SELECT NULL, p.id::text
                      FROM pipeline_runs p
                     WHERE p.status = 'running'
                       AND COALESCE(to_jsonb(p) ->> 'cancel_requested_at', '')
                           <> ''
                    UNION ALL
                    SELECT NULL, t.id::text
                      FROM transformation_runs t
                     WHERE t.status = 'running'
                       AND COALESCE(to_jsonb(t) ->> 'cancel_requested_at', '')
                           <> ''
                    """,
                    (sorted(exclude),),
                ).fetchall()
        except Exception:
            logger.warning(
                "Workspace DB: could not read the workflow runs being cancelled"
                " — failing them and their steps' runs as orphans",
                exc_info=True,
            )
            return NO_CANCELS
        return WorkflowCancels(
            runs=frozenset(row[0] for row in rows if row[0]),
            step_runs=frozenset(row[1] for row in rows if row[1]),
        )

    def orphaned_workflow_runs(
        self, exclude: Collection[str], cancels: WorkflowCancels
    ) -> list[WorkflowRunReport]:
        """Every ``running`` workflow run, as the report that fails it — but
        those in ``exclude``, whose real final report the worker still holds
        (``report_outbox``).

        For startup only (``main._finalize_orphaned_workflow_runs`` sends
        them through ``ReportWorkflowRun``, so the API's failed transition
        raises the notification, once). Workflow runs are reported to the
        API only, but where this database is the API's own the rows are
        here; a worker that has just started has no workflow in flight, and
        by the invariants of ``finalize_stale_runs`` no other worker does,
        so every ``running`` row is an orphan — no age margin, which is the
        point: the run is failed (and its workflow served again) right
        after the restart, not hours later. The running step fails, steps
        that never ran are skipped, finished ones are reported as they
        were. No workflow tables, or no database: none (the API's own
        stuck-run sweep covers those deployments).

        A run in ``cancels.runs`` (``workflow_cancels``: the same reading
        ``claim_orphaned_runs`` took, never a second one) is reported
        ``cancelled`` instead: the running step ``cancelled``, the rest as
        above. The worker stopped before it acted on the cancel, and stopped
        is what was asked for. A cancel asked for after that reading is not
        acted on here: the run is failed, like its step's run, and the API
        keeps that outcome unannounced.
        """
        if not self._workflow_tables_present():
            return []
        try:
            with self._connect() as conn:
                runs = conn.execute(
                    """
                    SELECT id::text, workflow_id::text, trigger, started_at
                      FROM workflow_runs
                     WHERE status = 'running'
                       AND id::text <> ALL(%s::text[])
                     ORDER BY created_at
                    """,
                    (sorted(exclude),),
                ).fetchall()
                if not runs:
                    return []
                steps = conn.execute(
                    "SELECT workflow_run_id::text, "
                    + _STEP_COLUMNS
                    + " FROM workflow_step_runs"
                    " WHERE workflow_run_id = ANY(%s::uuid[])"
                    " ORDER BY workflow_run_id, position",
                    ([row[0] for row in runs],),
                ).fetchall()
        except Exception:
            logger.warning(
                "Workspace DB: could not read running workflow runs — leaving "
                "them to the API's stuck-run sweep",
                exc_info=True,
            )
            return []
        now = datetime.now(UTC)
        return [
            _orphan_failure(
                (*run, run[0] in cancels.runs),
                [st for st in steps if st[0] == run[0]],
                now,
            )
            for run in runs
        ]

    def finished_workflow_run(self, run_id: str) -> WorkflowRunReport | RunLookup:
        """As ``finished_pipeline_run``, for a workflow run: its final report
        rebuilt from the ``workflow_runs`` row and its step rows.

        Those tables exist only where this database is workspace-api's own
        (``_workflow_tables_present``); a standalone store has none, and
        reads as NOT_FINISHED — the outbox is then the only record. Asked
        in the same connection as the run, so a database error is
        UNREADABLE, never "no tables".
        """
        desc = f"workflow run {run_id}"
        try:
            with self._connect() as conn:
                present = conn.execute(
                    "SELECT to_regclass('workflow_runs') IS NOT NULL"
                    " AND to_regclass('workflow_step_runs') IS NOT NULL",
                    (),
                ).fetchone()
                if not (present and present[0]):
                    return RunLookup.NOT_FINISHED
                run = conn.execute(
                    """
                    SELECT workflow_id::text, status, trigger, started_at,
                           completed_at, error_message
                      FROM workflow_runs
                     WHERE id = %s AND (status = 'running' OR workflow_runs."""
                    + _FINISHED
                    + ")",
                    (run_id,),
                ).fetchone()
                if run is None:
                    return RunLookup.NOT_FINISHED
                if run[1] == "running":
                    return RunLookup.STARTED
                steps = conn.execute(
                    "SELECT "
                    + _STEP_COLUMNS
                    + " FROM workflow_step_runs WHERE workflow_run_id = %s"
                    " ORDER BY position",
                    (run_id,),
                ).fetchall()
        except Exception:
            logger.warning(
                "Workspace DB: could not read the finished %s", desc, exc_info=True
            )
            return RunLookup.UNREADABLE
        workflow_id, status, trigger, started_at, completed_at, error = run
        return WorkflowRunReport(
            run_id=run_id,
            workflow_id=workflow_id,
            status=status,
            trigger=trigger,
            started_at=_iso(started_at),
            completed_at=_iso(completed_at),
            error_message=error,
            step_runs=[_step_report(row) for row in steps],
        )


_ORPHANED = "worker restarted mid-run"
# A step run's own run, ended by the startup claim while its workflow run
# was being cancelled.
_ORPHANED_CANCELLED = (
    "cancelled: its workflow run was cancelled (the worker restarted while it ran)"
)


def _iso(value: datetime | None) -> str:
    return value.astimezone(UTC).isoformat() if value is not None else ""


def _run_warnings(raw: Any) -> list[RunWarning]:
    """Stored warnings (``run_warnings_json``'s shape) back as RunWarnings;
    anything else in the column reads as none."""
    if not isinstance(raw, list):
        return []
    warnings: list[RunWarning] = []
    for w in raw:
        if not isinstance(w, dict):
            continue
        params = w.get("params")
        warnings.append(
            RunWarning(
                code=str(w.get("code", "")),
                message=str(w.get("message", "")),
                params=(
                    {str(k): str(v) for k, v in params.items()}
                    if isinstance(params, dict)
                    else {}
                ),
            )
        )
    return warnings


# A workflow_step_runs row as _step_report reads it.
# ``attempt`` (workspace-api migration 000031) through to_jsonb, so a schema
# before it reads as 0, "not counted".
_STEP_COLUMNS: LiteralString = (
    "position, kind, ref_id::text, name, status,"
    " COALESCE(pipeline_run_id::text, ''),"
    " COALESCE(transformation_run_id::text, ''),"
    " started_at, completed_at, error_message,"
    " COALESCE((to_jsonb(workflow_step_runs) ->> 'attempt')::int, 0)"
)


def _step_report(row: tuple[Any, ...]) -> WorkflowStepRunReport:
    """A step row (``_STEP_COLUMNS``) as the step's report."""
    position, kind, ref_id, name, status, p_run, t_run, s_at, c_at, err, att = row
    return WorkflowStepRunReport(
        position=position,
        kind=kind,
        ref_id=ref_id,
        name=name,
        status=status,
        pipeline_run_id=p_run,
        transformation_run_id=t_run,
        started_at=_iso(s_at),
        completed_at=_iso(c_at),
        error_message=err,
        attempt=att,
    )


def _orphan_failure(
    run: tuple[Any, ...], steps: list[tuple[Any, ...]], now: datetime
) -> WorkflowRunReport:
    """The final report of one orphaned workflow run (rows as selected in
    ``orphaned_workflow_runs``): failed, or cancelled when a cancel of it was
    asked for."""
    run_id, workflow_id, trigger, started_at, cancel = run
    step_runs: list[WorkflowStepRunReport] = []
    interrupted: WorkflowStepRunReport | None = None
    for row in steps:
        step = _step_report(row[1:])
        if step.status == "running":
            step.completed_at = now.isoformat()
            if cancel:
                step.status = "cancelled"
                step.error_message = _ORPHANED_CANCELLED
            else:
                step.status = "failed"
                step.error_message = (
                    f"{_ORPHANED} (the worker stopped while this step ran)"
                )
            interrupted = interrupted or step
        elif step.status == "pending":
            step.status = "skipped"
        step_runs.append(step)
    where = (
        f"step {interrupted.position + 1} ({interrupted.kind} {interrupted.name!r})"
        if interrupted is not None
        else ""
    )
    if cancel:
        message = (
            f"cancelled while {where} ran (the worker restarted)"
            if interrupted is not None
            else "cancelled between steps (the worker restarted)"
        )
    elif interrupted is not None:
        message = f"{where} failed: {_ORPHANED}"
    else:
        message = f"{_ORPHANED}, between steps"
    return WorkflowRunReport(
        run_id=run_id,
        workflow_id=workflow_id,
        status="cancelled" if cancel else "failed",
        trigger=trigger,
        started_at=_iso(started_at),
        completed_at=now.isoformat(),
        error_message=message,
        step_runs=step_runs,
    )
