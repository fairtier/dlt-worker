"""Main poll loop with graceful shutdown.

Polls the FairTier API for pipeline and transformation configurations,
evaluates cron schedules, and runs work that is due. Handles
SIGTERM/SIGINT for graceful shutdown (important in Kubernetes).
"""

from __future__ import annotations

import contextvars
import copy
import enum
import logging
import re
import signal
import threading
import time
import uuid
from collections.abc import Callable, Collection, Generator
from contextlib import contextmanager
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, datetime
from typing import Any, NamedTuple

from croniter import croniter

from dlt_worker import (
    config,
    cron_schedule,
    iceberg_stream,
    report_outbox,
    telemetry,
    workspace_db,
)
from dlt_worker.api_client import (
    APIClient,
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
from dlt_worker.health import start_health_server
from dlt_worker.pipeline_files import load_pipeline_configs
from dlt_worker.report_outbox import Entry, ReportOutbox
from dlt_worker.run_isolation import (
    CANCELLED_MESSAGE,
    run_pipeline_isolated,
    run_source_test_isolated,
    run_transformation_isolated,
)
from dlt_worker.scheduler_state import SchedulerState
from dlt_worker.snapshot import trigger_snapshot

logger = logging.getLogger(__name__)

# Shutdown flag
_shutdown = False

# Local-first run recording (WORKSPACE_DB_URL) — None means off.
_recorder: workspace_db.WorkspaceRecorder | None = None

# Central run-report retries when local-first recording is active: the
# local row is the record, central is only the Console cache — retry a
# few times, then log-and-continue. Never applies without the recorder
# (the central row is the only record then, but retrying can't help a
# run that already finished — keep the legacy single attempt).
_CENTRAL_REPORT_ATTEMPTS = 3
_CENTRAL_REPORT_RETRY_DELAY = 5

# Seconds between local stale-run sweeps (finalizing orphaned rows the
# central stuck-run sweep cannot see).
_STALE_SWEEP_INTERVAL = 3600

# Files mode: last-known source credentials per pipeline name, refreshed on
# every successful poll. In-memory ONLY — credentials must never touch
# disk unencrypted and must never be logged. A pipeline briefly absent
# from one poll response keeps its last-known credentials for the next
# central outage; entries are evicted only once the pipeline is gone from
# both a successful poll and an error-free file set (deleted for real —
# its credentials must not linger for the process lifetime). Fallback
# only: credentials decrypted from the checkout's .credentials.age files
# take precedence.
_creds_cache: dict[str, dict[str, Any]] = {}
# The poll's credentialDestination per pipeline name, kept and evicted like
# _creds_cache: a file with no binding of its own is checked against it
# (credential_binding), and a workspace-api restart must not stop it.
_dest_cache: dict[str, Any] = {}
# The server uid per pipeline name, as the last successful poll served it:
# what a file without ``id:`` runs and reports under while the API is down.
_uid_cache: dict[str, str] = {}
# The dlt_name the last successful poll served per pipeline name ("" from a
# workspace-api before 0.58.0), kept with _uid_cache: a file without ``id:``
# is checked against it during an outage as against the poll (_joins_poll).
_served_dlt_cache: dict[str, str] = {}

# Failure-aware backoff: start time of the last *failed* run per config —
# "pipeline/<state key>" for a pipeline, the id for a transformation
# (_failure_key). last_run_at only advances on success, so
# a deterministically failing scheduled config would otherwise re-fire
# every poll tick — thousands of attempts a day hammering the source and
# delaying every other pipeline. With this, the next attempt waits for the
# next cron slot after the last failure, same cadence as successes.
# Cleared on success. In-memory only: a restart forgets failures, costing
# at most one immediate re-fire.
_last_failure_at: dict[str, datetime] = {}


def _failure_key(cfg: PipelineConfig | TransformationConfig) -> str:
    """The backoff key: pipelines by their state key, transformations by id,
    in one map that a pipeline key can never collide in."""
    if isinstance(cfg, PipelineConfig):
        return "pipeline/" + _state_key(cfg)
    return cfg.id


def _state_key(cfg: PipelineConfig) -> str:
    """What scheduler.json and the failure backoff keep a pipeline under.

    Its ``dlt_name``, not its name: a name passes to another pipeline when
    one is deleted and another created under it, also while the old one's
    run is still going, and that run's finish must not stamp (or back off)
    the new one. A ``dlt_name`` stays with its pipeline, through a move and
    an un-archive too. The prefix keeps it apart from a name (a legacy
    ``dlt_name`` is a display name) and from an id; dlt refuses a ``/`` in
    a name. A file without the line (written by hand, until workspace-api's
    converge stamps it) is kept under the display name it runs under, which
    is the line the converge writes, so the key stays when it does; under
    its name only when dlt refuses the display name (then the run's name
    comes from the uid, which a file without ``id:`` learns only from the
    poll).
    """
    if not cfg.dlt_name and (legacy := _legacy_dlt_name(cfg)):
        return "dlt/" + legacy
    if cfg.dlt_name:
        return "dlt/" + cfg.dlt_name
    return cfg.name


# Workflows: start time of the last run this process began, per workflow id.
# The server's last_run_at is the real cron baseline (it covers failures and
# restarts); this only covers the window in which the start report has not
# landed, so a flapping API cannot make a scheduled workflow fire every tick.
_workflow_started_at: dict[str, datetime] = {}

# Final reports (pipeline, transformation, workflow) not delivered yet, by
# run id: each is kept here before its end write and its report are tried,
# and removed once both landed or were refused for good (report_outbox).
# Sent again at startup and at the start of every tick (_flush_outbox). In
# memory until run() opens the one on the worker's volume.
_outbox = ReportOutbox()
# A workflow whose last run's final report is still undelivered is held back
# — the server may still show that run pending — but only for this many
# failed attempts: a report the API keeps failing must not stop the workflow
# for good. The report itself is still sent until it lands, and the served
# id of that run is never run again however long it takes (_served_workflow).
_WORKFLOW_REPORT_MAX_ATTEMPTS = 10
# How long a served Run-now id may wait on its own record, as the outbox
# holds a workflow back: this many ticks whose workspace database could not
# say whether the id has run, or this many resends of its final report the
# API refused for good. Then the id is given up (_give_up): reported failed
# once, with the reason, and never run.
_SERVED_RUN_MAX_ATTEMPTS = _WORKFLOW_REPORT_MAX_ATTEMPTS


@dataclass
class _RunOutcome:
    """What one pipeline or transformation run in this tick ended as.

    Kept per tick so a workflow step whose target already ran in the same
    tick takes that run's outcome instead of running it a second time.
    """

    run_id: str
    status: str
    error_message: str = ""
    started_at: str = ""
    completed_at: str = ""


@dataclass
class _Tick:
    """State shared by the phases of one poll tick.

    Pipelines run first, then workflows, then transformations; each phase
    leaves behind what the later ones need to look targets up and to avoid
    running anything twice in one tick.
    """

    # The tick's time — the schedule baseline of every pipeline run this tick,
    # standalone or as a workflow step. A lambda so tests can move _utcnow.
    now: datetime = field(default_factory=lambda: _utcnow())
    # Files mode definitions of this tick, by pipeline name. Each carries the
    # uid it runs under (its ``id:``, else the one the poll serves for its
    # name) before anything after the pipelines phase looks at it.
    pipelines: dict[str, PipelineConfig] = field(default_factory=dict)
    polled: list[PipelineTrigger] | None = None
    state: SchedulerState | None = None
    # Uids of the pipelines that succeeded this tick, and pipeline runs by
    # uid: the uid a run ran under, never its name. A name passes to a new
    # pipeline when the old one is deleted and one is created under it, also
    # while the old one's run is still going, and the transformations and
    # workflows fetched after it already name the new one.
    succeeded: set[str] = field(default_factory=set)
    pipeline_runs: dict[str, _RunOutcome] = field(default_factory=dict)
    transformation_runs: dict[str, _RunOutcome] = field(default_factory=dict)
    # Run-now ids of transformations a workflow step took over this tick
    # (its attempt 1 ran under one, or re-sent its report): spent, whatever
    # the step's later attempts ended as.
    spent_run_ids: set[str] = field(default_factory=set)


def _configure_logging() -> None:
    """Configure root logging at INFO, taking over from dlt.

    force=True is essential: importing dlt (transitively, at module load)
    installs a root StreamHandler and sets the root level to WARNING. Without
    force, basicConfig is a no-op when a handler already exists, so the root
    level stays WARNING and every INFO log the worker emits (startup, "Running
    pipeline: X", run outcomes) is silently dropped — only ERRORs (e.g. a
    pipeline crash) get through, which is why file-drop failures were invisible
    in central Loki. force=True re-owns the root config at INFO.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )


def _handle_signal(signum: int, _frame: object) -> None:
    global _shutdown
    logger.info("Received signal %d, shutting down gracefully...", signum)
    _shutdown = True


def _utcnow() -> datetime:
    """The wall clock — one seam, so tests can move time."""
    return datetime.now(UTC)


def _should_run(cfg: PipelineConfig | TransformationConfig, now: datetime) -> bool:
    """Determine if a pipeline or transformation should run based on its
    cron schedule or trigger flag."""
    # A Run-now on a PIPELINE outranks `enabled`: disabling stops the
    # schedule, not a run a person just asked for. The server already agrees
    # — GetEnabledPipelines serves a disabled pipeline that has a pending run
    # (`enabled = true OR pr.id IS NOT NULL`) — so checking enabled first left
    # that run pending forever, with the Console showing a trigger that never
    # fired. In files mode this is not the poll overruling the file: only
    # trigger_now/pending_run_id are taken from the poll, and every definition
    # field (`enabled` included, when no trigger is present) still comes from
    # the checkout.
    #
    # Transformations are deliberately stricter and stay so: disabled means it
    # never runs — by schedule, by chain, or by trigger — which is why
    # GetEnabledTransformations filters on `enabled` alone and a disabled one
    # never reaches the worker at all.
    if cfg.trigger_now and isinstance(cfg, PipelineConfig):
        return True

    if not cfg.enabled:
        return False

    if cfg.trigger_now:
        return True

    if not cfg.schedule:
        return False

    # An invalid cron string must disable this one config, not raise into
    # the tick loop and abandon every other pipeline (files mode validates
    # at load, but central-delivered configs reach here unvalidated).
    # Invalid is what workspace-api refuses (cron_schedule), not croniter.
    if why := cron_schedule.problem(cfg.schedule):
        logger.warning(
            "Config %s has an invalid cron schedule %r (%s) — skipping",
            cfg.name,
            cfg.schedule,
            why,
        )
        return False

    # The cron baseline is the last success — or the last failure when
    # that is newer, so a failing config retries at its schedule's cadence
    # instead of every tick (trigger_now above bypasses this).
    baseline = cfg.last_run_at
    last_failure = _last_failure_at.get(_failure_key(cfg))
    if last_failure is not None and (baseline is None or last_failure > baseline):
        baseline = last_failure

    if baseline is None:
        return True  # never run before

    # is_valid can't catch date-arithmetic failures (croniter errors
    # subclass ValueError) — treat those as not-due too.
    try:
        next_run = croniter(
            cron_schedule.for_croniter(cfg.schedule), baseline
        ).get_next(datetime)
    except ValueError:
        logger.warning(
            "Config %s: cron schedule %r failed to evaluate — skipping",
            cfg.name,
            cfg.schedule,
        )
        return False
    return now >= next_run


def _delete_leftover_run_jobs() -> None:
    """Run Jobs of a worker that stopped mid-run: their pods hold a catalog
    token until they are gone."""
    if config.DBT_RUN_MODE != "pod":
        return
    from dlt_worker import dbt_job

    try:
        if count := dbt_job.delete_leftovers():
            logger.info("Deleted %d dbt run Job(s) left by an earlier worker", count)
    except Exception:
        logger.exception("Could not delete leftover dbt run Jobs")


def run() -> None:
    """Main loop: poll for work, run pipelines, report results."""
    global _recorder

    config.load()

    _configure_logging()

    telemetry.setup("worker", config.CUSTOMER_SLUG)

    _recorder = workspace_db.from_env()
    if _recorder:
        logger.info("Local-first run recording enabled (workspace database)")
    _open_outbox()

    # Only the process that actually runs dlt needs the patch, and with
    # subprocess isolation that is the child — run_isolation applies it
    # there. Skipping it here is what keeps dlt (~115 MB of imports, since
    # apply() reaches into dlt.destinations) out of the poll loop for good.
    if config.ICEBERG_LOAD_CHUNK_ROWS > 0 and not config.PIPELINE_SUBPROCESS:
        iceberg_stream.apply(
            config.ICEBERG_LOAD_CHUNK_ROWS,
            config.ICEBERG_LOAD_COMMIT_EVERY,
            config.ICEBERG_CREDENTIAL_REFRESH_SECONDS,
        )

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    client = APIClient(
        base_url=config.FAIRTIER_API_URL,
        customer_slug=config.CUSTOMER_SLUG,
        oidc_token_url=config.OIDC_TOKEN_URL,
        oidc_client_id=config.OIDC_CLIENT_ID,
        oidc_client_secret=config.OIDC_CLIENT_SECRET,
    )
    if not client.auth_enabled:
        logger.warning(
            "OIDC credentials not configured — FairTier API calls are "
            "unauthenticated and will be rejected once the API enforces "
            "tenant-bound auth"
        )

    # What the last worker knew but could not deliver goes first: those runs
    # are not orphans, and the claims below leave them alone. Runs next,
    # workflow runs last: an interrupted step's own run then already reads
    # failed when the workflow run's final report (naming that run, failed)
    # goes out and raises the workflow notification.
    _flush_outbox(client)
    _finalize_orphans(client)
    _delete_leftover_run_jobs()

    start_health_server(client, config.HEALTHZ_PORT, config.PIPELINES_DIR)

    logger.info(
        "dlt-worker started for customer=%s, polling every %ds",
        config.CUSTOMER_SLUG,
        config.POLL_INTERVAL_SECONDS,
    )

    last_sweep = time.monotonic()
    while not _shutdown:
        _tick(client)

        if _recorder and time.monotonic() - last_sweep >= _STALE_SWEEP_INTERVAL:
            _sweep_stale_runs(client)
            last_sweep = time.monotonic()

        # Sleep in small increments to respond to shutdown quickly — and to
        # answer source tests in between polls. A person is watching a
        # spinner for those, so they cannot wait for the next full tick.
        for elapsed in range(1, config.POLL_INTERVAL_SECONDS + 1):
            if _shutdown:
                break
            time.sleep(1)
            if (
                config.SOURCE_TEST_POLL_SECONDS > 0
                and elapsed % config.SOURCE_TEST_POLL_SECONDS == 0
            ):
                _serve_source_tests(client)

    telemetry.flush()
    logger.info("dlt-worker shut down cleanly")


def _serve_source_tests(client: APIClient) -> None:
    """Claim and run any queued source tests ("Test connection").

    Runs on the poll loop's own thread, so a probe delays the next tick by
    at most its own deadline (SOURCE_TEST_TIMEOUT_SECONDS, a minute by
    default). That is the right trade: scheduled work is minutes-granular,
    and a probe that cannot answer in a minute has answered.

    Never raises: a control plane too old to serve source tests, or one that
    is simply down, must not touch scheduling.
    """
    try:
        tests = client.get_pending_source_tests()
    except Exception:
        logger.warning("Failed to claim source tests", exc_info=True)
        return

    for test in tests:
        logger.info("Running source test %s (%s)", test.id, test.source_type)
        with telemetry.tracer.start_as_current_span(
            "dlt_worker.source_test",
            attributes={telemetry.ATTR_SOURCE_TYPE: test.source_type},
        ):
            report = run_source_test_isolated(test)
        logger.info("Source test %s: %s", test.id, report.status)
        client.report_source_test(report)


def _tick(client: APIClient) -> None:
    """One poll iteration, traced end to end.

    The tick span is the root of everything a run produces — the config
    fetch, each pipeline attempt (including the spans its subprocess emits)
    and each transformation hang off it, so one trace answers "what did the
    worker do at 04:00" without joining log lines by timestamp.
    """
    mode = "files"
    started = time.monotonic()
    outcome = "ok"

    with telemetry.tracer.start_as_current_span(
        "dlt_worker.poll", attributes={telemetry.ATTR_MODE: mode}
    ) as span:
        try:
            _poll_and_run(client)
        except Exception as exc:
            outcome = "error"
            # Type only, never the message: an exception escaping this far
            # can have quoted anything, credentials included. The scrubbed
            # detail is in the log line below.
            span.set_status(telemetry.error_status(type(exc).__name__))
            logger.exception("Unexpected error in poll loop")

    telemetry.poll_duration.record(
        time.monotonic() - started,
        {telemetry.ATTR_MODE: mode, telemetry.ATTR_OUTCOME: outcome},
    )


def _poll_and_run(client: APIClient) -> None:
    """One tick: pipelines, then workflows, then transformations.

    Workflows sit in the middle on purpose. After pipelines, so a step whose
    pipeline already ran by its own schedule this tick takes that run's
    outcome instead of loading the same data twice. Before transformations,
    so a pipeline a workflow ran still chains its trigger_after_pipeline
    transformations this tick, and a transformation a workflow already ran is
    not run again by its own schedule or chain.
    """
    _flush_outbox(client)
    tick = _Tick()
    _run_due_pipelines(client, tick)
    transformations = _fetch_transformation_configs(client)
    _run_due_workflows(client, tick, transformations)
    _run_due_transformations(client, tick.succeeded, transformations, tick)


class _PipelineRun(NamedTuple):
    """What ``_execute_pipeline`` did with one run id."""

    report: PipelineRunReport | None
    run_id: str
    # False: the start write found the row finished after _served_run had
    # found it not (another writer in between: workspace-api's archive of a
    # deleted pipeline fails its pending runs) and nothing was run; the next
    # tick's _served_run deals with the id.
    executed: bool = True


# Run ids already logged as not run again (_finished_here): a report the API
# keeps refusing, or an orphan waiting for the sweep, comes round every tick
# and says so once.
_redelivery_logged: set[str] = set()


def _first_notice(kind: str, run_id: str) -> bool:
    key = f"{kind}-{run_id}"
    first = key not in _redelivery_logged
    if len(_redelivery_logged) >= 10_000:
        _redelivery_logged.clear()
    _redelivery_logged.add(key)
    return first


def _served_run[C: (PipelineConfig, TransformationConfig)](
    kind: str, cfg: C, client: APIClient, *, also_due: bool
) -> C | None:
    """The config to run a due pipeline or transformation with, or None when
    nothing runs this tick.

    A run id executes at most once per worker database. A served Run-now id
    that has already finished here (_finished_here) is not run: its report is
    sent again, and that satisfies the Run-now. When the config was due for
    another reason as well (``also_due``: its cron, a chain, a workflow
    step), that reason gets a run of its own under a fresh id: the old run's
    outcome is not this tick's. An id the workspace database cannot be asked
    about is handled the same way and comes round next tick, so a database
    outage cannot run it twice either.
    """
    if not cfg.pending_run_id:
        return cfg
    run_id = cfg.pending_run_id
    if isinstance(cfg, PipelineConfig):
        pipeline = cfg

        def lookup(r: workspace_db.WorkspaceRecorder) -> _Lookup:
            return r.finished_pipeline_run(run_id, pipeline.dlt_name)

        def failure(reason: str) -> report_outbox.Report:
            return PipelineRunReport(
                pipeline_id=pipeline.id,
                status="failed",
                started_at="",
                completed_at=_iso_now(),
                error_message=reason,
                run_id=run_id,
                dlt_name=pipeline.dlt_name,
            )
    else:
        transformation = cfg

        def lookup(r: workspace_db.WorkspaceRecorder) -> _Lookup:
            return r.finished_transformation_run(run_id)

        def failure(reason: str) -> report_outbox.Report:
            return TransformationRunReport(
                transformation_id=transformation.id,
                status="failed",
                started_at="",
                completed_at=_iso_now(),
                error_message=reason,
                run_id=run_id,
            )

    if _finished_here(kind, run_id, lookup, failure, client) is False:
        return cfg
    if not also_due:
        return None
    return replace(cfg, trigger_now=False, pending_run_id="")


def _served_workflow(wf: WorkflowConfig, client: APIClient) -> WorkflowConfig:
    """The workflow config to judge due and run, under the same rule as
    _served_run: a served Run-now id that has already finished here is not
    run again — its final report is sent again — and one still ``running``
    or unknown waits. The config comes back without that Run-now then, so
    only its cron can make it due this tick, under a fresh id."""
    if not wf.pending_run_id:
        return wf
    run_id = wf.pending_run_id

    def lookup(r: workspace_db.WorkspaceRecorder) -> _Lookup:
        return r.finished_workflow_run(run_id)

    def failure(reason: str) -> report_outbox.Report:
        return WorkflowRunReport(
            run_id=run_id,
            workflow_id=wf.id,
            status="failed",
            trigger="manual",
            started_at="",
            completed_at=_iso_now(),
            error_message=reason,
            step_runs=[
                WorkflowStepRunReport(
                    position=s.position,
                    kind=s.kind,
                    ref_id=s.ref_id,
                    name=s.name,
                    status="skipped",
                )
                for s in wf.steps
            ],
        )

    if _finished_here(report_outbox.WORKFLOW, run_id, lookup, failure, client) is False:
        return wf
    return replace(wf, trigger_now=False, pending_run_id="")


type _Lookup = report_outbox.Report | workspace_db.RunLookup


@dataclass
class _ServedWait:
    """How long a served id has waited on its own record (_finished_here)."""

    # Ticks whose workspace database could not say whether it has run.
    unreadable: int = 0
    # Resends of its final report the API refused for good.
    rejected: int = 0
    # Reported failed once (_give_up): not run, not sent again.
    given_up: bool = False


# By "<kind>-<run id>"; in memory, so a restart starts the count again (the
# id still never runs: the outbox or the database still answers for it).
_served_waits: dict[str, _ServedWait] = {}


def _served_wait(kind: str, run_id: str) -> _ServedWait:
    key = f"{kind}-{run_id}"
    wait = _served_waits.get(key)
    if wait is None:
        if len(_served_waits) >= 10_000:
            _served_waits.clear()
        wait = _served_waits[key] = _ServedWait()
    return wait


def _finished_here(
    kind: str,
    run_id: str,
    lookup: Callable[[workspace_db.WorkspaceRecorder], _Lookup],
    failure: Callable[[str], report_outbox.Report],
    client: APIClient,
) -> bool | None:
    """Whether a served run id has already run in this worker's stores: True
    when it finished (its final report is then sent again) or was given up,
    False when it has not started here, None when it must wait (logged): its
    row is ``running`` (an orphan the startup claim or a sweep fails and
    reports — never run twice), or the workspace database cannot be read.

    ``lookup`` reads the id's row; ``failure`` builds the report that fails
    the id with a reason, for when its wait is over (_give_up).
    """
    wait = _served_waits.get(f"{kind}-{run_id}")
    if wait is not None and wait.given_up:
        # Its failure report, if still kept, goes out with the tick's flush.
        logger.debug("%s run %s was given up — not running it", kind, run_id)
        return True
    kept = _outbox.get(kind, run_id)
    if kept is not None:
        _redeliver(kind, run_id, kept.report, "outbox", client, failure)
        return True
    if _recorder is None:
        found: _Lookup = workspace_db.RunLookup.NOT_FINISHED
    else:
        found = lookup(_recorder)
    if found is workspace_db.RunLookup.NOT_FINISHED:
        if _outbox.ran(kind, run_id):
            # It started here (a workflow's start mark) or its final report
            # was kept here once and is gone (delivered, refused for good,
            # dropped by the outbox's bounds), and no row says how it ended: a workflow run on a box (the API serves
            # only pending rows), or no database. It ran: never again.
            _give_up(kind, run_id, failure, _GONE_REASON, client)
            return True
        _served_waits.pop(f"{kind}-{run_id}", None)
        return False
    if found is workspace_db.RunLookup.STARTED:
        telemetry.add_event("run.already_started", {telemetry.ATTR_RUN_ID: run_id})
        logger.log(
            logging.WARNING if _first_notice(kind, run_id) else logging.DEBUG,
            "%s run %s was started here and never recorded its end — not"
            " running it again; %s",
            kind.capitalize(),
            run_id,
            "the startup claim or workspace-api's stuck-run sweep fails it"
            if kind == report_outbox.WORKFLOW
            else "the stale-run sweep fails and reports it",
        )
        return None
    if found is workspace_db.RunLookup.UNREADABLE:
        wait = _served_wait(kind, run_id)
        wait.unreadable += 1
        telemetry.add_event(
            "run.finished_check_failed", {telemetry.ATTR_RUN_ID: run_id}
        )
        if wait.unreadable >= _SERVED_RUN_MAX_ATTEMPTS:
            _give_up(
                kind, run_id, failure, _UNREADABLE_REASON % wait.unreadable, client
            )
            return True
        logger.log(
            logging.WARNING if _first_notice(kind, run_id) else logging.DEBUG,
            "%s run %s: could not ask the workspace database whether it has"
            " already run — not running it this tick",
            kind.capitalize(),
            run_id,
        )
        return None
    _redeliver(kind, run_id, found, "workspace_db", client, failure)
    return True


def _finished_meanwhile(kind: str, run_id: str) -> None:
    """The start write found the row finished although _served_run had just
    found it not: something else wrote it in between (workspace-api's
    archive of a deleted pipeline fails its pending runs). Nothing runs and
    nothing is sent or booked; the next tick's _served_run deals with the id
    if it is served again."""
    telemetry.add_event("run.finished_meanwhile", {telemetry.ATTR_RUN_ID: run_id})
    logger.warning(
        "%s run %s finished in the workspace database just before it was to"
        " start — not running it",
        kind.capitalize(),
        run_id,
    )


_UNREADABLE_REASON = (
    "not run: the workspace database could not say whether this run had"
    " already run on this worker (asked %d times) — start it again"
)
_GONE_REASON = (
    "not run again: this worker already started it (or gave it up), and no"
    " final report of it is kept any more"
)
_REJECTED_REASON = (
    "not run again: it had already finished on this worker, but workspace-api"
    " refused its final report %d times"
)


def _redeliver(
    kind: str,
    run_id: str,
    report: report_outbox.Report,
    source: str,
    client: APIClient,
    failure: Callable[[str], report_outbox.Report],
) -> None:
    """Send the final report of a run that has already finished, instead of
    running it again.

    workspace-api can serve an id as pending that this worker has already
    run: with a standalone database, the run finished here but its final
    report never reached the API (still in the outbox, or dropped from it),
    and the API's row still reads pending. Running it again would load an
    append pipeline's rows twice. What the API is missing is the outcome, so
    that is what goes out: the outbox's entry when it still holds one
    (``source`` "outbox", with whatever local write it still owes), else the
    report rebuilt from the finished row ("workspace_db"). The API takes a
    final report over its pending row and announces the outcome once, so the
    id stops being served. One attempt here, besides the tick's flush of an
    outbox entry: a miss stays in the outbox for the next flush. A report
    the API refuses for good comes back rebuilt every tick it is served, so
    after _SERVED_RUN_MAX_ATTEMPTS refusals the id is given up (_give_up).
    """
    telemetry.add_event(
        "run.already_finished",
        {telemetry.ATTR_RUN_ID: run_id, "dlt_worker.redelivered_from": source},
    )
    logger.log(
        logging.WARNING if _first_notice(kind, run_id) else logging.DEBUG,
        "%s run %s has already finished (%s, per the %s) — not running it"
        " again; sending its final report again",
        kind.capitalize(),
        run_id,
        report.status,
        "kept final report" if source == "outbox" else "workspace database",
    )
    entry = _outbox.get(kind, run_id) or Entry(kind, report, local=False, central=True)
    # Owed or not: the API serving the id as pending says it lacks it.
    entry.central = True
    _, central = _deliver_final(entry, client, attempts=1)
    if central is ReportResult.DELIVERED:
        _served_waits.pop(f"{kind}-{run_id}", None)
    elif central is ReportResult.REJECTED:
        wait = _served_wait(kind, run_id)
        if wait.given_up:
            return
        wait.rejected += 1
        if wait.rejected >= _SERVED_RUN_MAX_ATTEMPTS:
            _give_up(kind, run_id, failure, _REJECTED_REASON % wait.rejected, client)


def _give_up(
    kind: str,
    run_id: str,
    failure: Callable[[str], report_outbox.Report],
    reason: str,
    client: APIClient,
) -> None:
    """End a served id's wait: report it failed with ``reason``, once, and
    never run it.

    Central only: the workspace database's row (if any) is left as it is —
    it may hold the run's real outcome, which a "failed" end write would
    overwrite. The report goes through the outbox like any final report, so
    a miss is sent again until it lands or is refused; the API takes it over
    its pending row and stops serving the id. Refused too, the id is not
    sent again or run in this process (``given_up``).
    """
    _served_wait(kind, run_id).given_up = True
    telemetry.add_event(
        "run.given_up",
        {telemetry.ATTR_RUN_ID: run_id, "dlt_worker.reason": reason},
    )
    logger.error(
        "%s run %s: giving up on it — %s; reporting it failed, never running it",
        kind.capitalize(),
        run_id,
        reason,
    )
    report = failure(reason)
    kept = _outbox.get(kind, run_id)
    if kept is not None and kept.local:
        # The refused report still owes its local write, and keeps it: the
        # failure, under the same key, is tried once and not kept.
        kept.central = False
        _outbox.save(kept)
        _report_run_central(
            lambda: _send_report(client, report), f"{kind} run {run_id}", 1
        )
        return
    _deliver_final(Entry(kind, report, local=False, central=True), client, attempts=1)


def _execute_pipeline(
    cfg: PipelineConfig,
    now: datetime,
    client: APIClient,
    trigger: str | None = None,
    on_start: Callable[[str], None] | None = None,
    cancel: threading.Event | None = None,
) -> _PipelineRun:
    """Run one due pipeline; returns its final report and run id.

    Callers ask _served_run first, so a served id that has finished here
    never gets this far; the start write still refuses one that finished
    in between (_finished_meanwhile), which is then not run either
    (``executed=False``).

    ``on_start`` is called with the run id once the run is recorded (the
    local row, when local-first) and before it executes — a workflow step
    reports its link to the run there, so a crash mid-run keeps it.
    ``cancel`` (a workflow step's) stops the run once set: it then ends
    ``cancelled``, recorded and reported as any final report is, and is no
    failure for the backoff.

    ``now`` is the tick's time — for a workflow step too, not the step's
    start: the schedule baseline (it backs
    ``_last_failure_at`` here and ``last_run_at`` in the caller), which must
    not move with queueing or the schedule drifts later every run. It is
    NOT this run's start — pipelines in one tick run one after another, so
    a run queued behind a long one starts long after the tick did. The run
    stamps its own start, and every record of it (local start row, central
    "running" mark, final report) carries that one value: durations stay
    honest, and the stuck-run sweep, which ages rows from started_at,
    cannot fail a short run for the time it spent waiting its turn.
    """
    logger.info("Running pipeline: %s (%s)", cfg.name, cfg.source_type)
    run_started_at = _utcnow()

    # Local-first: the run exists in the workspace database before it
    # starts — under the central pending id when there is one (one run,
    # one identity in both stores), else a worker-generated UUID.
    local_run_id = cfg.pending_run_id or str(uuid.uuid4())
    trigger = trigger or telemetry.trigger_kind(cfg)
    started = time.monotonic()

    with telemetry.tracer.start_as_current_span(
        "dlt_worker.pipeline.run",
        attributes={
            telemetry.ATTR_PIPELINE_ID: cfg.id,
            telemetry.ATTR_PIPELINE_NAME: cfg.name,
            telemetry.ATTR_SOURCE_TYPE: cfg.source_type,
            telemetry.ATTR_DATASET: cfg.dataset_name,
            telemetry.ATTR_WRITE_DISPOSITION: cfg.write_disposition,
            telemetry.ATTR_TRIGGER: trigger,
            telemetry.ATTR_RUN_ID: local_run_id,
        },
    ) as span:
        if _recorder:
            started_row = _recorder.record_pipeline_run_start(
                local_run_id, cfg.id, run_started_at
            )
            if started_row is workspace_db.StartResult.FINISHED:
                _finished_meanwhile("pipeline", local_run_id)
                return _PipelineRun(None, local_run_id, False)
        if on_start is not None:
            on_start(local_run_id)

        # Mark a triggered run as "running" before execution, so the Console
        # stops showing it as queued. Only triggered runs: a scheduled run has
        # no row on the API side yet, and the final report creates it.
        # A failure here needs no fallback — the final report carries the same
        # id and is an upsert, so the row converges either way.
        if cfg.pending_run_id:
            ok = client.report_pipeline_run(
                PipelineRunReport(
                    pipeline_id=cfg.id,
                    status="running",
                    started_at=run_started_at.isoformat(),
                    completed_at="",
                    run_id=cfg.pending_run_id,
                    dlt_name=cfg.dlt_name,
                )
            )
            if not ok:
                span.add_event("central.mark_running_failed")
                logger.warning(
                    "Failed to mark run %s as running; the final report will "
                    "reconcile it",
                    cfg.pending_run_id,
                )

        report = _run_with_retry(
            cfg, local_run_id, client, run_started_at, cancel=cancel
        )
        if report is not None:
            if report.status == "success":
                _last_failure_at.pop(_failure_key(cfg), None)
            elif report.status != "cancelled":
                _last_failure_at[_failure_key(cfg)] = now
            span.set_attribute(telemetry.ATTR_STATUS, report.status)
            span.set_attribute(telemetry.ATTR_ROWS, report.rows_loaded)
            if report.status not in ("success", "cancelled"):
                # error_message is scrubbed at the source (pipeline_runner)
                # — nothing credential-shaped reaches the span.
                span.set_status(telemetry.error_status(report.error_message))
            telemetry.record_pipeline_run(
                cfg, report, time.monotonic() - started, trigger
            )
    return _PipelineRun(report, local_run_id)


def _run_due_pipelines(client: APIClient, tick: _Tick | None = None) -> set[str]:
    """Run all due pipelines. Returns the uids of pipelines that succeeded.

    Definitions and schedules come from the pipelines checkout; the poll is
    consumed only for Run-now triggers, the last-run watermark, and the
    source credentials that have no file to come from. A control-plane
    outage degrades (no history, no triggers, possibly no credentials)
    instead of stopping scheduled ingestion.

    There is no longer an alternative: the legacy poll-is-truth mode, in
    which the API served whole definitions and PIPELINES_DIR was optional,
    was retired in the pipelines-as-files Phase 2.5 cleanup along with the
    definition fields it read.

    ``tick`` (optional) receives what the later phases of the same tick need:
    the definitions, the poll, the scheduler state and every run's outcome.
    """
    if tick is None:
        tick = _Tick()

    files = load_pipeline_configs(config.PIPELINES_DIR, config.AGE_KEY_FILE)
    # From the ``id:`` the files still carry (written until names are the
    # only identity): enough to re-key old state and to join an API that
    # serves only ids, without asking the API.
    polled = client.try_get_pipeline_triggers()
    configs = _one_file_per_id(
        files.configs, {p.id: p.name for p in polled or [] if p.name}
    )
    file_names = {c.name for c in configs}
    moved = _moved_files(configs, polled)
    # The poll joins a file by its id only at the name it serves for it;
    # scheduler state keeps every file's id, a moved one's too, so its last
    # run is there when the move is taken.
    names_by_id = {c.id: c.name for c in configs if c.id and c.name not in moved}
    file_ids = {c.id for c in configs if c.id}
    file_keys = {_state_key(c) for c in configs}
    state = SchedulerState.load(config.DLT_STATE_DIR)
    # Before anything prunes: an entry an older worker wrote under the name
    # or the id is not under the file's key, and losing it would fire the
    # pipeline at once.
    state.adopt_names({c.name: _state_key(c) for c in configs})
    state.sync_ids({c.id: _state_key(c) for c in configs if c.id})

    tick.polled = polled
    tick.state = state
    by_name: dict[str, PipelineTrigger] = {}
    if polled is None:
        telemetry.add_event("central.unreachable")
        logger.warning(
            "FairTier API unreachable — scheduling from files, "
            "credentials from .credentials.age files or the in-memory cache"
        )
    else:
        for p in polled:
            # The file decides while it carries an id: its stem is where the
            # worker runs it from, also before the converge has moved a file
            # whose name the API changed (migration 000015). An API older
            # than names serves only the id. One with neither has no file
            # to run from.
            p.name = names_by_id.get(p.id) or p.name
            if not p.name:
                if p.pending_run_id:
                    logger.warning(
                        "Pending run for pipeline %s has no definition file yet "
                        "(mirror lag?) — will fire once the file lands",
                        p.id,
                    )
                continue
            names_by_id.setdefault(p.id, p.name)
            by_name[p.name] = p
            _creds_cache[p.name] = p.source_credentials
            _dest_cache[p.name] = p.credential_destination
            _uid_cache[p.name] = p.id
            _served_dlt_cache[p.name] = p.dlt_name
            if p.pending_run_id and p.name not in file_names:
                logger.warning(
                    "Pending run for pipeline %s has no definition file yet "
                    "(mirror lag?) — will fire once the file lands",
                    p.name,
                )

    # Drop scheduler entries for deleted pipelines — but never on a
    # partial read: a transiently broken file must not lose its
    # last_run_at and re-fire on repair.
    if not files.had_errors:
        state.prune(file_keys | file_ids)
        # Same standard of proof for cached credentials: evict only when
        # the pipeline is gone from this error-free file set AND from a
        # successful poll. Absence from just one poll keeps the entry for
        # the next outage.
        if polled is not None:
            for stale in list(_creds_cache):
                if stale not in file_names and stale not in by_name:
                    del _creds_cache[stale]
                    _uid_cache.pop(stale, None)
                    _served_dlt_cache.pop(stale, None)
            for stale in list(_dest_cache):
                if stale not in by_name:
                    # Unlike credentials: a pipeline the poll no longer lists
                    # (disabled, deleted) has no saved destination to vouch for.
                    del _dest_cache[stale]

    joined: list[PipelineConfig] = []
    for cfg in configs:
        if cfg.name in moved:
            _skip_moved(cfg, moved[cfg.name])
            continue
        if not cfg.id:
            # A file without id: runs under the uid the poll serves for its
            # name (or served last, while the API is down: never when the
            # poll answered without it, a pipeline deleted since or not yet
            # imported). Set for every file before any runs: workflow steps
            # find their pipeline by it.
            served = by_name.get(cfg.name)
            if served is not None:
                uid, served_dlt = served.id, served.dlt_name
            elif polled is not None:
                uid, served_dlt = "", ""
            else:
                uid = _uid_cache.get(cfg.name, "")
                served_dlt = _served_dlt_cache.get(cfg.name, "")
            if uid and not _joins_poll(cfg, uid, served_dlt):
                # The checkout lags a delete and re-create under this name:
                # the file is the old pipeline's, the uid the new one's. Not
                # run, and its poll record (run now, last run) not taken,
                # until the converge writes the new pipeline's file.
                _skip_mismatched(cfg, uid, served_dlt)
                by_name.pop(cfg.name, None)
                continue
            cfg.id = uid
        _mismatch_reported.pop(cfg.name, None)
        _moved_reported.pop(cfg.name, None)
        joined.append(cfg)
    configs = joined
    tick.pipelines = {c.name: c for c in configs}

    for cfg in configs:
        if _shutdown:
            break
        # One broken config must not abandon the rest of the tick.
        try:
            _process_file_pipeline(cfg, by_name, tick, client)
        except Exception as exc:
            _tick_error(cfg.name, exc)
            logger.exception(
                "Pipeline %s: tick processing failed — continuing with the rest",
                cfg.name,
            )

    return tick.succeeded


def _tick_error(name: str, exc: Exception) -> None:
    """Note on the tick span that one config blew up mid-tick.

    Exception *type* only: these handlers catch everything, and the message
    of an arbitrary exception can quote credentials. The full (scrubbed)
    traceback goes to the log.
    """
    telemetry.add_event(
        "config.tick_error",
        {"dlt_worker.config.name": name, "exception.type": type(exc).__name__},
    )


def _skipped(cfg: PipelineConfig, reason: str) -> None:
    """Note on the tick span that a due pipeline was not run.

    A skip is invisible in run history — there is no run row for something
    that never started — so the tick span is the only place it shows up.
    """
    telemetry.add_event(
        "pipeline.skipped",
        {
            telemetry.ATTR_PIPELINE_ID: cfg.id,
            telemetry.ATTR_PIPELINE_NAME: cfg.name,
            "dlt_worker.skip_reason": reason,
        },
    )


def _resolve_credentials(
    cfg: PipelineConfig, polled: list[PipelineTrigger] | None
) -> str | None:
    """Give ``cfg`` the credentials it runs with; returns why it cannot run,
    or None when it can.

    Precedence: the checkout's .credentials.age file (git truth, no
    fallback), then the in-memory poll cache, else nothing. Either way the
    poll's destination for them comes along (credential_binding).
    """
    # The caches are keyed by name; a pipeline re-created under the name
    # (a new uid) must not be offered the old one's entries.
    cached = _uid_cache.get(cfg.name, cfg.id) == cfg.id
    if polled is None:
        cfg.served_destination = _dest_cache.get(cfg.name) if cached else None
    else:
        cfg.served_destination = next(
            (p.credential_destination for p in polled if _is_poll_of(p, cfg)), None
        )
    if not cfg.id:
        # No uid: neither the file's id: nor a poll has named it, so
        # workspace-api has not imported the file yet. A run could be
        # neither recorded nor reported; the import names it within a sweep.
        return "not_imported_yet"
    if cfg.has_file_credentials:
        # Decrypted from the checkout — git truth wins; no fallback.
        return None
    if cached and cfg.name in _creds_cache:
        # A cached {} is a valid "known credential-less" entry.
        cfg.source_credentials = _creds_cache[cfg.name]
        return None
    if polled is None:
        return "no_credentials_central_unreachable"
    # The poll succeeded but this pipeline wasn't in the response (deleted
    # centrally, or file-mirror lag on delete). Running would produce a
    # guaranteed failed run with empty credentials. A genuinely
    # credential-less pipeline is covered above: its poll record caches {}.
    return "not_in_poll_response"


def _one_file_per_id(
    configs: list[PipelineConfig], served: dict[str, str]
) -> list[PipelineConfig]:
    """Keep one file per id.

    A copied file (``cp orders.yaml orders-copy.yaml``) is not a second
    pipeline: workspace-api does not import it and removes it at its next
    converge. Until then, running both would load twice into one dlt state.
    The file at the name the API serves for the id is kept; with no served
    name (an older API, an outage), the shortest stem, which is the original
    rather than a copy named after it.
    """
    winner: dict[str, PipelineConfig] = {}
    for cfg in configs:
        if not cfg.id:
            continue
        best = winner.get(cfg.id)
        if best is None or _better_file(cfg, best, served.get(cfg.id, "")):
            winner[cfg.id] = cfg
    kept: list[PipelineConfig] = []
    for cfg in configs:
        if cfg.id and winner[cfg.id] is not cfg:
            logger.warning(
                "Pipeline file %s carries the id of %s — not running it",
                cfg.name,
                winner[cfg.id].name,
            )
            continue
        kept.append(cfg)
    return kept


def _better_file(cfg: PipelineConfig, best: PipelineConfig, served: str) -> bool:
    if (cfg.name == served) != (best.name == served):
        return cfg.name == served
    return (len(cfg.name), cfg.name) < (len(best.name), best.name)


def _moved_files(
    configs: list[PipelineConfig], polled: list[PipelineTrigger] | None
) -> dict[str, str]:
    """The files carrying an ``id:`` whose stem is not the name workspace-api
    serves for that id, each with that name: files moved in git (``git mv``)
    that workspace-api has not taken.

    workspace-api names a pipeline by its file and never moves a file
    itself, so the stem and the served name differ only for a move: one it
    has not read yet, which it takes within a sweep and then serves under
    the new name, or one it refused, which it keeps under the old name until
    the moved file is fixed (README "A refused move keeps its pipeline";
    and it refuses every file with an ``id:`` line). Either way the moved
    file does not run until the poll serves its name. A file without
    ``id:`` already waits so (``_resolve_credentials``: no uid). While the
    API is down, the name served last (``_uid_cache``) decides; with none
    (an API before names, a worker that never polled), the file does.
    """
    if polled is not None:
        served = {p.id: p.name for p in polled if p.id and p.name}
    else:
        served = {uid: name for name, uid in _uid_cache.items() if uid}
    out: dict[str, str] = {}
    for cfg in configs:
        name = served.get(cfg.id) if cfg.id else None
        if name and name != cfg.name:
            out[cfg.name] = name
    return out


# The served name a moved file was last logged for, per file name.
_moved_reported: dict[str, str] = {}


def _skip_moved(cfg: PipelineConfig, served: str) -> None:
    _skipped(cfg, "moved_file_not_taken")
    if _moved_reported.get(cfg.name) == served:
        return
    _moved_reported[cfg.name] = served
    logger.warning(
        "Pipeline file %s carries the id of %s, which workspace-api serves as "
        "%s: a move it has not taken (yet, or refused) — not running it until "
        "it serves the new name",
        cfg.name,
        cfg.id,
        served,
    )


# The (uid, served dlt_name) a file's mismatch was last logged for, per name:
# the check fails on every tick until the converge catches up.
_mismatch_reported: dict[str, tuple[str, str]] = {}


def _skip_mismatched(cfg: PipelineConfig, uid: str, served_dlt: str) -> None:
    _skipped(cfg, "dlt_name_mismatch")
    if _mismatch_reported.get(cfg.name) == (uid, served_dlt):
        return
    _mismatch_reported[cfg.name] = (uid, served_dlt)
    logger.warning(
        "Pipeline %s: the file's dlt name is not the one workspace-api keeps "
        "for %s (%s) — the checkout has not caught up with a re-created "
        "pipeline, or the file's dlt_name was edited; not running it",
        cfg.name,
        uid,
        served_dlt,
    )


def _joins_poll(cfg: PipelineConfig, uid: str, served_dlt: str) -> bool:
    """Whether a file without ``id:`` is the pipeline the poll serves under
    its name: the dlt name the file would run under is the one workspace-api
    keeps for ``uid``.

    That is the file's ``dlt_name`` line, else what the worker derives
    without one (``pipeline_runner.dlt_pipeline_name``: the display name, or
    ``pipeline_<uid hex>`` when dlt refuses that), which is also what
    workspace-api stamps when it imports such a file. An empty
    ``served_dlt`` is a workspace-api before 0.58.0, which does not serve
    it: the join cannot be checked, which is not a mismatch.
    """
    if not served_dlt:
        return True
    return (cfg.dlt_name or _derived_dlt_name(cfg, uid)) == served_dlt


def _derived_dlt_name(cfg: PipelineConfig, uid: str) -> str:
    """The dlt name a file without a ``dlt_name`` line runs under:
    ``pipeline_runner.dlt_pipeline_name``'s fallback, without importing dlt
    into the poll loop. The display name when dlt accepts it as a file name
    component (``FileStorage.validate_file_name_component``: pathvalidate's
    Universal rules, a too-long name allowed, and none of ``. % { }``), else
    ``pipeline_<uid hex>``. For the latter the name comes from the uid it is
    checked against, so such a file always joins; its display name is the
    only thing that could tell two pipelines apart, and dlt cannot use it.
    """
    return _legacy_dlt_name(cfg) or "pipeline_" + uid.replace("-", "").lower()


def _legacy_dlt_name(cfg: PipelineConfig) -> str:
    """The display name (``display_name:``, else the older ``name:``) when
    dlt accepts it as a pipeline name, else ""."""
    import pathvalidate

    legacy = cfg.display_name or cfg.name
    valid = bool(legacy) and not _DLT_INVALID_CHARACTERS.search(legacy)
    if valid:
        try:
            pathvalidate.validate_filename(legacy, platform="Universal")
        except pathvalidate.ValidationError as exc:
            valid = exc.reason == pathvalidate.ErrorReason.INVALID_LENGTH
    return legacy if valid else ""


# dlt's FILE_COMPONENT_INVALID_CHARACTERS (dlt.common.storages.file_storage).
_DLT_INVALID_CHARACTERS = re.compile(r"[.%{}]")


def _is_poll_of(p: PipelineTrigger, cfg: PipelineConfig) -> bool:
    """Whether a poll record is this pipeline's: by the id when both have
    one (the file's stem may not be the name the API serves yet), else by
    name."""
    if p.id and cfg.id:
        return p.id == cfg.id
    return bool(p.name) and p.name == cfg.name


def _process_file_pipeline(
    cfg: PipelineConfig,
    by_name: dict[str, PipelineTrigger],
    tick: _Tick,
    client: APIClient,
) -> None:
    """Process one pipeline within a tick (schedule, run, record)."""
    state = tick.state
    assert state is not None  # set by _run_due_pipelines before this runs
    now = tick.now
    api_cfg = by_name.get(cfg.name)

    # One-time migration: adopt central's last_run_at so existing
    # pipelines don't re-fire on the first files-mode tick.
    key = _state_key(cfg)
    if key not in state and api_cfg is not None and api_cfg.last_run_at:
        state.seed(key, api_cfg.last_run_at, cfg.id)
    cfg.last_run_at = state.get(key)

    # Triggers are the only definition-adjacent data taken from the
    # poll; polled schedule/enabled/definitions are ignored.
    if api_cfg is not None:
        cfg.trigger_now = api_cfg.trigger_now
        cfg.pending_run_id = api_cfg.pending_run_id

    if not _should_run(cfg, now):
        return

    reason = _resolve_credentials(cfg, tick.polled)
    if reason is not None:
        _skipped(cfg, reason)
        logger.warning(
            "Skipping pipeline %s: %s — retrying next tick",
            cfg.name,
            _CREDENTIAL_SKIP_REASONS[reason],
        )
        return

    served = _served_run(
        report_outbox.PIPELINE,
        cfg,
        client,
        also_due=_should_run(replace(cfg, trigger_now=False), now),
    )
    if served is None:
        # A Run-now that already ran (its report sent again; its own tick
        # booked it), or one that cannot be checked yet (the next tick).
        return
    run = _execute_pipeline(served, now, client)
    if run.executed:
        _record_pipeline_outcome(served, run.report, run.run_id, tick)


_CREDENTIAL_SKIP_REASONS = {
    "no_credentials_central_unreachable": (
        "no credential file, no cached credentials, and the FairTier API is unreachable"
    ),
    "not_in_poll_response": (
        "no credential file and the poll response does not include it"
    ),
    "not_imported_yet": (
        "workspace-api does not know the pipeline yet (a file without id: that"
        " no poll has named)"
    ),
}


def _record_pipeline_outcome(
    cfg: PipelineConfig,
    report: PipelineRunReport | None,
    run_id: str,
    tick: _Tick,
) -> None:
    """Book a finished pipeline run into the tick and the scheduler state.

    Shared by a standalone run and a workflow step. Either way the cron
    baseline recorded is the tick's time (``tick.now``), never the moment
    the run got its turn: a step runs after every due pipeline of the tick,
    and recording its start would push the pipeline's next slot later each
    time it runs in a workflow.
    """
    status = report.status if report is not None else "failed"
    tick.pipeline_runs[cfg.id] = _RunOutcome(
        run_id=run_id,
        status=status,
        error_message=report.error_message if report is not None else "",
        started_at=report.started_at if report is not None else "",
        completed_at=report.completed_at if report is not None else "",
    )
    if status != "success":
        return
    tick.succeeded.add(cfg.id)
    # Record the tick that admitted the run (see the docstring), mirroring
    # central semantics (last_run_at = created_at of the last success).
    # Success-only: a failure backs off through _last_failure_at instead.
    if tick.state is not None:
        tick.state.record(_state_key(cfg), tick.now, cfg.id)
    # Extra best-effort snapshot so scheduler.json lands in the
    # post-run commit instead of waiting for the autosave window
    # (a crash in between would re-fire the run once).
    trigger_snapshot(cfg.name)


def _fetch_transformation_configs(client: APIClient) -> list[TransformationConfig]:
    """This tick's transformation configs; empty on any error.

    Transformation errors must never affect pipeline processing.
    """
    try:
        return client.get_transformation_configs()
    except Exception:
        logger.warning("Failed to fetch transformation configs", exc_info=True)
        return []


def _run_due_transformations(
    client: APIClient,
    succeeded_pipelines: set[str],
    configs: list[TransformationConfig] | None = None,
    tick: _Tick | None = None,
) -> None:
    """Run all due dbt transformations.

    A transformation is due on manual trigger, on its cron schedule, or
    chained after a pipeline that succeeded in this same iteration. Unlike
    pipelines there is no retry: dbt failures are code errors, not
    transient — report immediately.

    ``configs`` are fetched when not given. With a ``tick``, a
    transformation a workflow step already ran this tick is not run again —
    by schedule, chain or trigger: the step's run was that run.
    """
    if configs is None:
        configs = _fetch_transformation_configs(client)
    if not configs:
        return

    now = _utcnow()
    # A run a workflow's cancel stopped is not this config's run: it is
    # judged on its own, as another step would run it afresh (_reusable).
    ran: set[str] = set()
    spent: set[str] = set()
    if tick is not None:
        ran = {
            i for i, o in tick.transformation_runs.items() if o.status != "cancelled"
        }
        spent = tick.spent_run_ids

    for cfg in configs:
        if _shutdown:
            break
        if cfg.id in ran:
            continue
        if cfg.trigger_now and cfg.pending_run_id and cfg.pending_run_id in spent:
            # Its Run-now is the run a workflow step took over (the cancel
            # then ended that step): the id is spent, its outcome reported.
            # A schedule or a chain may still be due.
            cfg = replace(cfg, trigger_now=False, pending_run_id="")

        # One broken config must not abandon the rest of the tick.
        try:
            # By the uid the run ran under, never the pipeline's name: a
            # pipeline deleted and created again under its name while the old
            # one ran is another pipeline, and its transformations are not
            # chained after the old one's run.
            after = cfg.trigger_after_pipeline_id
            chained = bool(cfg.enabled and after and after in succeeded_pipelines)
            due = _should_run(cfg, now)
            if not (due or chained):
                continue
            ran.add(cfg.id)
            served = _served_run(
                report_outbox.TRANSFORMATION,
                cfg,
                client,
                also_due=chained or _should_run(replace(cfg, trigger_now=False), now),
            )
            if served is None:
                continue
            due = _should_run(served, now)
            trigger = (
                "manual" if served.trigger_now else "schedule" if due else "chained"
            )
            report = _execute_transformation(served, now, client, trigger)
            if tick is not None and report is not None:
                tick.transformation_runs[cfg.id] = _transformation_outcome(report)
        except Exception as exc:
            _tick_error(cfg.name, exc)
            logger.exception(
                "Transformation %s: tick processing failed — continuing with the rest",
                cfg.name,
            )


def _transformation_outcome(report: TransformationRunReport) -> _RunOutcome:
    return _RunOutcome(
        run_id=report.run_id,
        status=report.status,
        error_message=report.error_message,
        started_at=report.started_at,
        completed_at=report.completed_at,
    )


def _execute_transformation(
    cfg: TransformationConfig,
    now: datetime,
    client: APIClient,
    trigger: str,
    on_start: Callable[[str], None] | None = None,
    cancel: threading.Event | None = None,
) -> TransformationRunReport | None:
    """Run one transformation, record it locally first, report it centrally.

    The one code path for a standalone run and a workflow step alike.
    ``on_start`` and ``cancel`` as for ``_execute_pipeline``, and as there callers ask
    _served_run first; a run the start write finds finished all the same
    (_finished_meanwhile) is not run, and None is returned.

    ``now`` is the schedule baseline (it backs ``_last_failure_at``), as for
    ``_execute_pipeline``; the run stamps its own start, because
    transformations run after every pipeline and workflow of the tick and one
    after another. The local start row and the central report carry that one
    value — the child's own clock would otherwise disagree with the local row.
    """
    logger.info("Running transformation: %s", cfg.name)
    run_started_at = _utcnow()

    # Local-first: same identity rules as pipelines (central pending id
    # when triggered, else a worker-generated UUID).
    local_run_id = cfg.pending_run_id or str(uuid.uuid4())
    started = time.monotonic()

    with telemetry.tracer.start_as_current_span(
        "dlt_worker.transformation.run",
        attributes={
            telemetry.ATTR_TRANSFORMATION_ID: cfg.id,
            telemetry.ATTR_TRANSFORMATION_NAME: cfg.name,
            telemetry.ATTR_TRIGGER: trigger,
            telemetry.ATTR_RUN_ID: local_run_id,
        },
    ) as span:
        if _recorder:
            started_row = _recorder.record_transformation_run_start(
                local_run_id, cfg.id, run_started_at
            )
            if started_row is workspace_db.StartResult.FINISHED:
                _finished_meanwhile("transformation", local_run_id)
                return None
        if on_start is not None:
            on_start(local_run_id)

        report = run_transformation_isolated(cfg, cancel=cancel)
        if (
            report.status not in ("success", "cancelled")
            and cancel is not None
            and cancel.is_set()
        ):
            # A failure that beat the cancel to the supervisor: stopped.
            _cancel_failure(report, "it failed as it was cancelled")
        # Same single-identity rule as pipelines: the report is an
        # upsert on the id the run was recorded under, so a scheduled
        # run cannot end up as two rows.
        report.run_id = local_run_id
        report.started_at = run_started_at.isoformat()
        if report.status == "success":
            _last_failure_at.pop(_failure_key(cfg), None)
        elif report.status != "cancelled":
            _last_failure_at[_failure_key(cfg)] = now

        span.set_attribute(telemetry.ATTR_STATUS, report.status)
        span.set_attribute("dlt_worker.dbt.commit_sha", report.commit_sha)
        span.set_attribute("dlt_worker.dbt.models_total", report.models_total)
        span.set_attribute("dlt_worker.dbt.models_failed", report.models_failed)
        span.set_attribute("dlt_worker.dbt.tests_total", report.tests_total)
        span.set_attribute("dlt_worker.dbt.tests_failed", report.tests_failed)
        if report.status not in ("success", "cancelled"):
            # Sanitized at the source (transformation_runner) — no
            # git token can reach the span.
            span.set_status(telemetry.error_status(report.error_message))
        telemetry.record_transformation_run(cfg, report, time.monotonic() - started)

        _deliver_final(
            Entry(
                report_outbox.TRANSFORMATION,
                report,
                local=_recorder is not None,
                central=True,
            ),
            client,
        )
    return report


# --- workflows ---
#
# A workflow is a linear list of steps, each an existing pipeline or
# transformation. The worker does not get a second way to run either: a step
# goes through _execute_pipeline / _execute_transformation, so isolation,
# retries, local-first recording and the run's own report are exactly those
# of a standalone run. The workflow run itself is reported with
# ReportWorkflowRun — an idempotent upsert carrying every step every time —
# after each transition.


def _workflow_due(wf: WorkflowConfig, now: datetime) -> str | None:
    """The trigger that makes a workflow due ("manual" / "schedule"), or None.

    A Run-now outranks ``enabled``, as for pipelines: disabling stops the
    schedule, not a run a person asked for (the server serves a disabled
    workflow only when it has a pending run). The cron baseline is the
    server's last_run_at — the start of the last run whatever its outcome,
    so a failing workflow waits for its next slot like a successful one.
    """
    if wf.trigger_now:
        return "manual"
    if not wf.enabled or not wf.schedule:
        return None
    if why := cron_schedule.problem(wf.schedule):
        logger.warning(
            "Workflow %s has an invalid cron schedule %r (%s) — skipping",
            wf.name,
            wf.schedule,
            why,
        )
        return None

    baseline = wf.last_run_at
    local = _workflow_started_at.get(wf.id)
    if local is not None and (baseline is None or local > baseline):
        baseline = local
    if baseline is None:
        return "schedule"  # never run before
    try:
        next_run = croniter(cron_schedule.for_croniter(wf.schedule), baseline).get_next(
            datetime
        )
    except ValueError:
        logger.warning(
            "Workflow %s: cron schedule %r failed to evaluate — skipping",
            wf.name,
            wf.schedule,
        )
        return None
    return "schedule" if now >= next_run else None


def _finalize_orphans(client: APIClient) -> None:
    """At startup: the two claims below, on one reading of the outbox and
    of the workflow cancels (``WorkspaceRecorder.workflow_cancels``), so a
    cancel that lands between them cannot end a step ``cancelled`` while
    its pipeline or transformation run is ``failed``."""
    if _recorder is None:
        return
    exclude = _outbox.run_ids()
    cancels = _recorder.workflow_cancels(exclude)
    _finalize_orphaned_runs(client, exclude, cancels)
    _finalize_orphaned_workflow_runs(client, exclude, cancels)


def _finalize_orphaned_runs(
    client: APIClient,
    exclude: Collection[str],
    cancels: workspace_db.WorkflowCancels,
) -> None:
    """At startup: fail the pipeline/transformation runs a killed worker left
    ``running``, and report each failure through the normal report path.

    A freshly started worker has no run in flight (see
    ``WorkspaceRecorder.claim_orphaned_runs`` for the invariants), so every
    ``running`` row is dead — and a dead ``running`` pipeline row is what
    ``TriggerPipeline`` answers Run now with, so it must not wait for the
    2 h stale sweep. Every row but the runs whose real final report the
    outbox still holds: those are not dead, only undelivered, and their
    report (sent just before this) closes them with the real outcome. The
    local SQL claim is the record (where this database is the API's own, it
    IS the API's row); the report is what a run failing any other way
    sends, so the API's ``notifyRun`` raises the usual
    "pipeline/transformation failed" notification once, and a standalone
    store's central row is finalized too. An interrupted workflow step thus
    yields exactly what a step failing for any other reason does: its run's
    notification plus the one workflow notification
    (``_finalize_orphaned_workflow_runs``, which runs after this).

    One attempt per report, no retry sleeps: startup must not stall on an
    unreachable API. A report that misses waits in the outbox like any
    other undelivered final report, and goes out with the next tick.
    """
    if _recorder is None:
        return
    pipelines, transformations = _recorder.claim_orphaned_runs(exclude, cancels)
    _report_claimed(client, pipelines, transformations)


def _sweep_stale_runs(client: APIClient) -> None:
    """Between ticks: fail the ``running`` rows older than 2 hours
    (``WorkspaceRecorder.finalize_stale_runs``) and report each, as the
    startup claim does — failed in SQL alone, they would raise no
    notification, and the API's own sweep never sees them once they are
    failed."""
    if _recorder is None:
        return
    pipelines, transformations = _recorder.finalize_stale_runs(_outbox.run_ids())
    _report_claimed(client, pipelines, transformations)


def _report_claimed(
    client: APIClient,
    pipelines: list[PipelineRunReport],
    transformations: list[TransformationRunReport],
) -> None:
    """Report runs the worker failed in SQL: their local write is done."""
    for report in pipelines:
        _deliver_final(
            Entry(report_outbox.PIPELINE, report, local=False, central=True),
            client,
            attempts=1,
        )
    for t_report in transformations:
        _deliver_final(
            Entry(report_outbox.TRANSFORMATION, t_report, local=False, central=True),
            client,
            attempts=1,
        )


def _finalize_orphaned_workflow_runs(
    client: APIClient,
    exclude: Collection[str],
    cancels: workspace_db.WorkflowCancels,
) -> None:
    """At startup: end the workflow runs a killed worker left ``running`` —
    ``failed``, or ``cancelled`` when a cancel of the run was asked for
    (``WorkspaceRecorder.orphaned_workflow_runs``).

    Through ``ReportWorkflowRun``, not SQL, so the API's transition into
    ``failed`` raises the one failure notification (and a run the API's own
    stuck-run sweep already failed is no longer ``running``, so it is not
    found here: no second notification). A run whose real final report the
    outbox holds is left out: that report says how it ended. A report that
    does not land waits in the outbox like any undelivered final report —
    the next ticks retry it — and if it never lands, the API's sweep fails
    the run and notifies. Needs the workspace database to find the runs
    (``WorkspaceRecorder.orphaned_workflow_runs``); without one, the API's
    sweep is the only path.
    """
    if _recorder is None:
        return
    for report in _recorder.orphaned_workflow_runs(exclude, cancels):
        entry = Entry(report_outbox.WORKFLOW, report, local=False, central=True)
        _, result = _deliver_final(entry, client, attempts=1)
        if result is ReportResult.DELIVERED:
            logger.warning(
                "Reported workflow run %s (workflow %s) %s: left running by a "
                "previous worker",
                report.run_id,
                report.workflow_id,
                report.status,
            )


def _run_due_workflows(
    client: APIClient,
    tick: _Tick,
    transformations: list[TransformationConfig],
) -> None:
    """Run every due workflow, one after the other, each step in order.

    Never raises: a control plane that predates workflows answers "none"
    (get_workflow_configs), and one broken workflow must not abandon the
    others or the transformations that follow.
    """
    try:
        workflows = client.get_workflow_configs()
    except Exception:
        logger.warning("Failed to fetch workflow configs", exc_info=True)
        return
    if not workflows:
        return

    transformations_by_id = {t.id: t for t in transformations}
    for wf in workflows:
        if _shutdown:
            break
        try:
            if _held_back(wf):
                # The API has not taken the last run's outcome, so this
                # config may still show it pending — running now could run
                # one Run-now twice.
                logger.warning(
                    "Workflow %s: last run's final report not delivered yet — "
                    "holding the workflow back",
                    wf.name,
                )
                continue
            now = _utcnow()
            trigger = _workflow_due(wf, now)
            if trigger == "manual" and wf.pending_run_id:
                # A served id runs at most once here, however long its
                # report takes to land (_served_workflow).
                served = _served_workflow(wf, client)
                if served is not wf:
                    wf, trigger = served, _workflow_due(served, now)
            if trigger is None:
                continue
            _execute_workflow(wf, trigger, tick, transformations_by_id, client)
        except Exception as exc:
            _tick_error(wf.name, exc)
            logger.exception(
                "Workflow %s: tick processing failed — continuing with the rest",
                wf.name,
            )


def _held_back(wf: WorkflowConfig) -> bool:
    entry = _outbox.workflow_entry(wf.id)
    return (
        entry is not None
        and entry.central
        and entry.attempts < _WORKFLOW_REPORT_MAX_ATTEMPTS
    )


def _iso_now() -> str:
    return _utcnow().isoformat()


def _send_workflow_report(
    client: APIClient, report: WorkflowRunReport
) -> WorkflowReportAnswer:
    """One best-effort attempt. A miss is not retried here: the next
    transition re-sends the whole run, and the final one is kept in the
    outbox until it lands. The answer says, besides, whether the run is to
    be stopped (``cancel_requested``)."""
    answer = client.report_workflow_run(report)
    if not isinstance(answer, WorkflowReportAnswer):
        # A bare ReportResult (or a bool): no word on a cancel.
        answer = WorkflowReportAnswer(_as_result(answer))
    if not answer:
        telemetry.add_event(
            "workflow.report_failed", {telemetry.ATTR_RUN_ID: report.run_id}
        )
    return answer


def _report_rejected(report: WorkflowRunReport) -> None:
    """A final report the API refused for good: log it, count it, move on."""
    telemetry.add_event(
        "workflow.report_dropped",
        {
            telemetry.ATTR_WORKFLOW_ID: report.workflow_id,
            "dlt_worker.reason": "rejected",
        },
    )
    logger.error(
        "Dropping the final report of workflow run %s (%s): the API rejected it "
        "as invalid or the workflow is gone — not retrying",
        report.run_id,
        report.status,
    )


class _WorkflowReporter:
    """Sends a workflow run's reports, and learns from their answers whether
    the run is to be stopped (``cancel``, set once any answer says so).

    The main thread mutates the one report object between transitions and
    sends it with ``send``, which keeps a copy of what it sent. While a step
    runs (``watching``) a background thread sends that copy again every
    WORKFLOW_CANCEL_POLL_SECONDS — the run's current report, so the server
    takes nothing it has not already had — only to ask the question. Every
    send holds one lock, so the two threads never send at once and the
    background one never sends a report older than the main thread's last.
    """

    def __init__(self, client: APIClient, report: WorkflowRunReport) -> None:
        self._client = client
        self._report = report
        self._lock = threading.Lock()
        self._latest: WorkflowRunReport | None = None
        self.cancel = threading.Event()

    def send(self) -> ReportResult:
        """Report the run as it is now (main thread only)."""
        snapshot = copy.deepcopy(self._report)
        with self._lock:
            self._latest = snapshot
            answer = _send_workflow_report(self._client, snapshot)
        self._note(answer)
        return answer.result

    def _resend(self, client: APIClient) -> None:
        with self._lock:
            if self._latest is None:
                return
            answer = _send_workflow_report(client, self._latest)
        self._note(answer)

    def _note(self, answer: WorkflowReportAnswer) -> None:
        if answer.cancel_requested and not self.cancel.is_set():
            logger.warning(
                "Workflow run %s: the FairTier API asks to cancel it — stopping",
                self._report.run_id,
            )
            self.cancel.set()

    @contextmanager
    def watching(self) -> Generator[None]:
        """Ask for a cancel in the background while the block runs (a step,
        its retries' waits included). Off with WORKFLOW_CANCEL_POLL_SECONDS=0:
        a cancel is then only learnt from the reports between steps."""
        interval = config.WORKFLOW_CANCEL_POLL_SECONDS
        if interval <= 0:
            yield
            return
        stop = threading.Event()
        # Its own HTTP session and token cache, and the step's trace context:
        # its sends are spans of the step, not traces of their own.
        client = self._client.for_thread()
        ctx = contextvars.copy_context()

        def poll() -> None:
            while not stop.wait(interval) and not self.cancel.is_set():
                try:
                    ctx.run(self._resend, client)
                except Exception:
                    logger.warning(
                        "Workflow run %s: asking whether it was cancelled failed",
                        self._report.run_id,
                        exc_info=True,
                    )

        thread = threading.Thread(target=poll, name="workflow-cancel-poll", daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
            client.close()


class _StepRun(enum.Enum):
    """What one attempt of a step did with its target."""

    # Failed without running anything (disabled, missing, no credentials):
    # not retried, the same check would fail the same way.
    NOT_RUN = "not_run"
    # Took the run its target already made this tick.
    REUSED = "reused"
    # Ran the target.
    EXECUTED = "executed"


def _step_label(step: WorkflowStepConfig | WorkflowStepRunReport) -> str:
    return f"step {step.position + 1} ({step.kind} {step.name!r})"


def _execute_workflow(
    wf: WorkflowConfig,
    trigger: str,
    tick: _Tick,
    transformations_by_id: dict[str, TransformationConfig],
    client: APIClient,
) -> WorkflowRunReport:
    """Run one due workflow to its end and report it.

    Callers ask _served_workflow first, so a served id that has already run
    here (its final report in the outbox, or its row finished in the
    workspace database) never gets this far.

    Every report's answer may ask to cancel the run (_WorkflowReporter): the
    start report's and each step's end report's stop it before the next
    step, the ones sent while a step runs stop that step's run (its process
    group is killed, run_isolation). The step that was running then ends
    ``cancelled``, every later one ``skipped``, the run ``cancelled``.
    A failed step stops the run unless its ``on_failure`` is "continue";
    either way the run ends ``failed`` when any step failed.
    """
    # The pending id is the run the person queued; reporting it as running
    # is also what clears trigger_now server-side.
    run_id = wf.pending_run_id or str(uuid.uuid4())
    if wf.pending_run_id:
        # A workflow run has no row of its own here until its end: without
        # this mark, a worker killed mid-run whose reports all missed would
        # find the served id still pending and run it again.
        _outbox.mark_ran(report_outbox.WORKFLOW, run_id)
    started = _utcnow()
    started_mono = time.monotonic()
    _workflow_started_at[wf.id] = started
    logger.info("Running workflow: %s (%d steps, %s)", wf.name, len(wf.steps), trigger)

    report = WorkflowRunReport(
        run_id=run_id,
        workflow_id=wf.id,
        status="running",
        trigger=trigger,
        started_at=started.isoformat(),
        step_runs=[
            WorkflowStepRunReport(
                position=s.position,
                kind=s.kind,
                ref_id=s.ref_id,
                name=s.name,
                max_attempts=s.retries + 1,
            )
            for s in wf.steps
        ],
    )
    reporter = _WorkflowReporter(client, report)

    with telemetry.tracer.start_as_current_span(
        "dlt_worker.workflow.run",
        attributes={
            telemetry.ATTR_WORKFLOW_ID: wf.id,
            telemetry.ATTR_WORKFLOW_NAME: wf.name,
            telemetry.ATTR_TRIGGER: trigger,
            telemetry.ATTR_RUN_ID: run_id,
        },
    ) as span:
        reporter.send()

        cancelled = ""  # where the cancel stopped the run
        shut_down = ""
        failed: list[WorkflowStepRunReport] = []
        for step, step_run in zip(wf.steps, report.step_runs, strict=True):
            if reporter.cancel.is_set():
                cancelled = f"cancelled before {_step_label(step)} ran"
                break
            if _shutdown:
                shut_down = f"worker shut down before {_step_label(step)} ran"
                break

            # The "running" report goes out from the step, once it knows
            # the run it is about to make (announce): it then names that
            # run, and a step that fails or reuses a run without running
            # anything goes straight to its outcome.
            step_run.status = "running"
            step_run.started_at = _iso_now()

            with telemetry.tracer.start_as_current_span(
                "dlt_worker.workflow.step",
                attributes={
                    telemetry.ATTR_WORKFLOW_ID: wf.id,
                    telemetry.ATTR_STEP_POSITION: step.position,
                    telemetry.ATTR_STEP_KIND: step.kind,
                },
            ) as step_span:
                try:
                    with reporter.watching():
                        _run_step_attempts(
                            step,
                            step_run,
                            tick,
                            transformations_by_id,
                            client,
                            reporter,
                        )
                except Exception as exc:
                    # Type only, never the message (it can quote anything).
                    step_run.status = "failed"
                    step_run.error_message = f"internal error ({type(exc).__name__})"
                    logger.exception(
                        "Workflow %s: step %d crashed", wf.name, step.position + 1
                    )
                step_span.set_attribute(telemetry.ATTR_STATUS, step_run.status)
                step_span.set_attribute(telemetry.ATTR_ATTEMPT, step_run.attempt)
                if step_run.status not in ("success", "cancelled"):
                    step_span.set_status(telemetry.error_status(step_run.error_message))
            step_run.completed_at = step_run.completed_at or _iso_now()

            if step_run.status == "cancelled":
                cancelled = f"cancelled while {_step_label(step)} ran"
                break
            if step_run.status != "success":
                failed.append(step_run)
                if step.on_failure != "continue":
                    break
            reporter.send()

        if cancelled:
            report.status = "cancelled"
            report.error_message = cancelled
            span.add_event(
                "workflow.cancelled",
                {telemetry.ATTR_RUN_ID: run_id, "dlt_worker.reason": cancelled},
            )
        elif shut_down:
            report.status = "failed"
            report.error_message = shut_down
        elif failed:
            first = failed[0]
            report.status = "failed"
            report.error_message = (
                f"{_step_label(first)} failed: "
                f"{first.error_message or 'no error message'}"
            )
            if len(failed) > 1:
                report.error_message += (
                    f" (and {len(failed) - 1} more step(s) failed after it)"
                )
        else:
            report.status = "success"

        # Whatever did not get to run is skipped — a stopping failure, a
        # cancel or a shutdown ends the workflow.
        for step_run in report.step_runs:
            if step_run.status == "pending":
                step_run.status = "skipped"
        report.completed_at = _iso_now()

        span.set_attribute(telemetry.ATTR_STATUS, report.status)
        if report.status == "failed":
            span.set_status(telemetry.error_status(report.error_message))
        attrs = {
            telemetry.ATTR_WORKFLOW_NAME: wf.name,
            telemetry.ATTR_STATUS: report.status,
            telemetry.ATTR_TRIGGER: trigger,
        }
        telemetry.workflow_runs.add(1, attrs)
        telemetry.workflow_run_duration.record(time.monotonic() - started_mono, attrs)

        _deliver_final(
            Entry(report_outbox.WORKFLOW, report, local=False, central=True),
            client,
            attempts=1,
        )

    logger.info("Workflow %s: %s", wf.name, report.status)
    return report


def _run_step_attempts(
    step: WorkflowStepConfig,
    step_run: WorkflowStepRunReport,
    tick: _Tick,
    transformations_by_id: dict[str, TransformationConfig],
    client: APIClient,
    reporter: _WorkflowReporter,
) -> None:
    """Run one step, with its retries, and leave its outcome on ``step_run``.

    Attempt 1 is the step's first run of its target (or the run it reused).
    An attempt that ran something and failed is followed by another, under a
    fresh run id, while there are retries left (``step.retries``), after
    ``retry_delay_seconds`` doubled for each attempt before it; the step is
    reported ``running`` again with that run and its attempt. A step that
    failed without running anything is not retried. A cancel during the wait
    ends the step ``cancelled``, a shutdown leaves it failed.
    """

    def announce() -> None:
        reporter.send()

    step_run.attempt = 1
    ran = _run_workflow_step(
        step, step_run, tick, transformations_by_id, client, announce, reporter.cancel
    )
    _cancelled_meanwhile(step_run, reporter.cancel)
    while (
        step_run.status == "failed"
        and ran is not _StepRun.NOT_RUN
        and step_run.attempt <= step.retries
    ):
        delay = step.retry_delay_seconds * 2 ** (step_run.attempt - 1)
        telemetry.add_event(
            "workflow.step_retry",
            {
                telemetry.ATTR_STEP_POSITION: step.position,
                telemetry.ATTR_ATTEMPT: step_run.attempt,
                "dlt_worker.run.retry_delay_seconds": delay,
            },
        )
        logger.warning(
            "Workflow step %d (%s %s) failed (attempt %d of %d), retrying in %ds: %s",
            step.position + 1,
            step.kind,
            step.name,
            step_run.attempt,
            step.retries + 1,
            delay,
            step_run.error_message,
        )
        if not _wait_to_retry(delay, reporter.cancel):
            if reporter.cancel.is_set():
                step_run.status = "cancelled"
                step_run.error_message = (
                    f"cancelled while waiting to retry (attempt {step_run.attempt}"
                    f" failed: {step_run.error_message or 'no error message'})"
                )
                step_run.completed_at = _iso_now()
            return
        attempt = step_run.attempt
        run_ids = (step_run.pipeline_run_id, step_run.transformation_run_id)
        step_run.attempt += 1
        step_run.status = "running"
        step_run.error_message = ""
        step_run.completed_at = ""
        ran = _run_workflow_step(
            step,
            step_run,
            tick,
            transformations_by_id,
            client,
            announce,
            reporter.cancel,
            fresh=True,
        )
        if ran is _StepRun.NOT_RUN:
            # Nothing ran this time (the target was disabled meanwhile): the
            # step stays on the attempt that did, and that attempt's run.
            step_run.attempt = attempt
            step_run.pipeline_run_id, step_run.transformation_run_id = run_ids
        _cancelled_meanwhile(step_run, reporter.cancel)


def _cancelled_meanwhile(
    step_run: WorkflowStepRunReport, cancel: threading.Event
) -> None:
    """A step that failed while its run was being cancelled was stopped, not
    failed: whatever its attempt did, the person asked for the run to end."""
    if step_run.status == "failed" and cancel.is_set():
        step_run.status = "cancelled"
        step_run.error_message = (
            f"cancelled (it failed as it was cancelled:"
            f" {step_run.error_message or 'no error message'})"
        )


def _wait_to_retry(seconds: int, cancel: threading.Event) -> bool:
    """Wait before a step's retry: True once waited, False when a cancel or
    a shutdown came first."""
    for _ in range(seconds):
        if _shutdown or cancel.is_set():
            return False
        time.sleep(1)
    return not (_shutdown or cancel.is_set())


def _fail_step(step_run: WorkflowStepRunReport, message: str) -> None:
    step_run.status = "failed"
    step_run.error_message = message


def _end_step(step_run: WorkflowStepRunReport, status: str, message: str) -> None:
    """A step's outcome from its run's final report."""
    if status in ("success", "cancelled"):
        step_run.status = status
        step_run.error_message = "" if status == "success" else message
    else:
        _fail_step(step_run, message)


def _reuse_outcome(
    step: WorkflowStepConfig, step_run: WorkflowStepRunReport, prior: _RunOutcome
) -> None:
    """Satisfy a step with a run its target already made this tick.

    The target ran minutes ago by its own schedule, trigger or another
    workflow; running it again would load (or build) the same thing twice.
    A failure is taken over too — that run already exhausted its own
    retries; the step's own retries (``WorkflowStep.retries``) then run the
    target afresh. A run another workflow's cancel stopped is not taken
    (_reusable): nobody cancelled this one.
    """
    telemetry.add_event(
        "workflow.step_reused_run",
        {
            telemetry.ATTR_STEP_POSITION: step.position,
            telemetry.ATTR_STEP_KIND: step.kind,
            telemetry.ATTR_RUN_ID: prior.run_id,
        },
    )
    logger.info(
        "Workflow step %d (%s %s) already ran this tick (run %s, %s) — taking that run",
        step.position + 1,
        step.kind,
        step.name,
        prior.run_id,
        prior.status,
    )
    if step.kind == "pipeline":
        step_run.pipeline_run_id = prior.run_id
    else:
        step_run.transformation_run_id = prior.run_id
    step_run.status = "success" if prior.status == "success" else "failed"
    if prior.status != "success":
        step_run.error_message = (
            f"its run earlier in this tick failed: {prior.error_message}"
        )
    step_run.started_at = prior.started_at or step_run.started_at
    step_run.completed_at = prior.completed_at


def _reusable(prior: _RunOutcome | None, fresh: bool) -> _RunOutcome | None:
    """The run a step takes instead of running its target: none for a retry
    (``fresh``), nor one that a cancel stopped."""
    if fresh or prior is None or prior.status == "cancelled":
        return None
    return prior


def _run_workflow_step(
    step: WorkflowStepConfig,
    step_run: WorkflowStepRunReport,
    tick: _Tick,
    transformations_by_id: dict[str, TransformationConfig],
    client: APIClient,
    announce: Callable[[], None],
    cancel: threading.Event | None = None,
    *,
    fresh: bool = False,
) -> _StepRun:
    """Run one attempt of a step and leave its outcome on ``step_run``.

    ``announce`` reports the workflow run with this step ``running``; a
    step that executes a run calls it once that run has its id (and its
    local row), after setting the id on ``step_run``. ``cancel`` stops the
    run it makes. ``fresh`` (a retry) runs the target under a new id, never
    taking a run it already made this tick.
    """
    if step.kind == "pipeline":
        return _run_pipeline_step(
            step, step_run, tick, client, announce, cancel, fresh=fresh
        )
    if step.kind == "transformation":
        return _run_transformation_step(
            step,
            step_run,
            tick,
            transformations_by_id,
            client,
            announce,
            cancel,
            fresh=fresh,
        )
    _fail_step(step_run, f"unknown step kind {step.kind!r}")
    return _StepRun.NOT_RUN


def _run_pipeline_step(
    step: WorkflowStepConfig,
    step_run: WorkflowStepRunReport,
    tick: _Tick,
    client: APIClient,
    announce: Callable[[], None],
    cancel: threading.Event | None = None,
    *,
    fresh: bool = False,
) -> _StepRun:
    # Not step.ref_enabled: for a pipeline the definition file's `enabled`
    # wins, as for every other pipeline field in files mode — the
    # database-derived ref_enabled can lag the checkout (worker contract).
    # Checked before reuse, so a disabled pipeline that ran this tick on its
    # own Run-now still fails the step, as a disabled target must.
    # By uid, never by name: the workflow configs are fetched after the
    # pipelines phase, so a pipeline deleted and created again under its
    # name meanwhile is named by the step but not yet by the checkout, whose
    # file under that name (and any run of it this tick) is the old one's.
    found = next(
        (c for c in tick.pipelines.values() if c.id and c.id == step.ref_id), None
    )
    if found is not None and not found.enabled:
        _fail_step(step_run, "pipeline is disabled (in its definition file)")
        return _StepRun.NOT_RUN
    prior = _reusable(tick.pipeline_runs.get(step.ref_id), fresh)
    if prior is not None:
        _reuse_outcome(step, step_run, prior)
        return _StepRun.REUSED
    if found is None:
        _fail_step(
            step_run,
            "pipeline not found: no definition in the pipelines checkout "
            "(not mirrored yet, deleted, or its file does not load)",
        )
        return _StepRun.NOT_RUN
    # A copy: this tick's config object carries the pipeline's own trigger
    # fields, and a step is not the pipeline's Run-now.
    cfg = replace(found, trigger_now=False, pending_run_id="")
    reason = _resolve_credentials(cfg, tick.polled)
    if reason is not None:
        _fail_step(step_run, f"pipeline cannot run: {_CREDENTIAL_SKIP_REASONS[reason]}")
        return _StepRun.NOT_RUN
    if fresh:
        # A retry re-reads the definition and credentials first, as the
        # pipeline's own retries do (_refresh_config): a fix saved while the
        # step was failing is what makes the next attempt a different one.
        _refresh_config(cfg, client)
        if not cfg.enabled:
            _fail_step(step_run, "pipeline is disabled (in its definition file)")
            return _StepRun.NOT_RUN

    # tick.now, not the step's start: it is the pipeline's schedule
    # baseline (see _record_pipeline_outcome). The run stamps its own start.
    def started(run_id: str) -> None:
        step_run.pipeline_run_id = run_id
        announce()

    report, run_id, executed = _execute_pipeline(
        cfg, tick.now, client, trigger="workflow", on_start=started, cancel=cancel
    )
    if executed:
        _record_pipeline_outcome(cfg, report, run_id, tick)
    step_run.pipeline_run_id = run_id
    if report is not None:
        _end_step(step_run, report.status, report.error_message)
        step_run.completed_at = report.completed_at
    else:
        _fail_step(step_run, "")
    return _StepRun.EXECUTED if executed else _StepRun.NOT_RUN


def _run_transformation_step(
    step: WorkflowStepConfig,
    step_run: WorkflowStepRunReport,
    tick: _Tick,
    transformations_by_id: dict[str, TransformationConfig],
    client: APIClient,
    announce: Callable[[], None],
    cancel: threading.Event | None = None,
    *,
    fresh: bool = False,
) -> _StepRun:
    if not step.ref_enabled:
        _fail_step(step_run, "transformation is disabled")
        return _StepRun.NOT_RUN
    prior = _reusable(tick.transformation_runs.get(step.ref_id), fresh)
    if prior is not None:
        _reuse_outcome(step, step_run, prior)
        return _StepRun.REUSED
    cfg = transformations_by_id.get(step.ref_id)
    if cfg is None:
        _fail_step(
            step_run,
            "transformation not found in this tick's transformation configs",
        )
        return _StepRun.NOT_RUN

    # The config as served, pending_run_id included: if the transformation
    # also has a Run-now queued, this run is that run — one run satisfies
    # both, and the transformation phase after this one skips it. Not for a
    # retry: that id is taken by the attempt before.
    # tick.now is only the failure-backoff baseline; the run stamps its own
    # start (_execute_transformation).
    def started(run_id: str) -> None:
        step_run.transformation_run_id = run_id
        announce()

    if fresh:
        served = replace(cfg, trigger_now=False, pending_run_id="")
    else:
        # A queued Run-now that already ran here is satisfied by sending its
        # report again; the step is still a run of its own, under a fresh id.
        found = _served_run(report_outbox.TRANSFORMATION, cfg, client, also_due=True)
        assert found is not None  # never None with also_due
        served = found
        if cfg.trigger_now and cfg.pending_run_id:
            tick.spent_run_ids.add(cfg.pending_run_id)
    report = _execute_transformation(
        served, tick.now, client, "workflow", on_start=started, cancel=cancel
    )
    if report is None:
        # Its served id finished between the check and the start write
        # (_finished_meanwhile): the step is still a run of its own.
        report = _execute_transformation(
            replace(served, trigger_now=False, pending_run_id=""),
            tick.now,
            client,
            "workflow",
            on_start=started,
            cancel=cancel,
        )
        assert report is not None  # a fresh id: never finished
    tick.transformation_runs[cfg.id] = _transformation_outcome(report)
    step_run.transformation_run_id = report.run_id
    _end_step(step_run, report.status, report.error_message)
    step_run.completed_at = report.completed_at
    return _StepRun.EXECUTED


# Fields a retry's config re-read must NOT take from the checkout: the
# run's identity belongs to the tick that started it. `name` is the key the
# fresh copy was found by, and `id` the uid the run is recorded under (a
# file without id: got it from the poll); the trigger fields were consumed when the run
# was admitted (re-reading them could re-arm a Run-now that already
# fired); `last_run_at` is the scheduler's, not the file's.
_RUN_IDENTITY_FIELDS = frozenset(
    {"id", "name", "trigger_now", "pending_run_id", "last_run_at"}
)


def _same_pipeline(fresh: PipelineConfig, cfg: PipelineConfig) -> bool:
    """Whether a re-read file is still the pipeline a run started as.

    By the uid when the file carries one, and by ``dlt_name`` always: a
    pipeline created again under a deleted one's name gets a new
    ``dlt_name``, and an edit of the line is refused by workspace-api, so a
    different one is another pipeline's file (or one the API will not take).
    A file that gains the line keeps the name it ran under (workspace-api
    writes the display name, or ``pipeline_<id hex>`` for one dlt refuses;
    pipeline_runner.dlt_pipeline_name) and is the same pipeline.
    """
    if fresh.id and fresh.id != cfg.id:
        return False
    if fresh.dlt_name == cfg.dlt_name:
        return True
    return not cfg.dlt_name and fresh.dlt_name == _derived_dlt_name(cfg, cfg.id)


def _reload_definition(name: str) -> PipelineConfig | None:
    """The checkout's *current* definition for one pipeline, or None.

    The whole set is reloaded and matched on the name, exactly as a tick
    does, so the re-read applies the same validation.
    """
    files = load_pipeline_configs(config.PIPELINES_DIR, config.AGE_KEY_FILE)
    for cfg in files.configs:
        if cfg.name == name:
            return cfg
    return None


def _repoll(cfg: PipelineConfig, client: APIClient) -> PipelineTrigger | None:
    """Re-fetch this pipeline's poll record, or None.

    None means "keep what the run started with": neither an unreachable API
    nor a poll that no longer lists the pipeline is evidence that the
    credentials or their destination changed, and blanking them would
    guarantee the next attempt fails.
    """
    polled = client.try_get_pipeline_triggers()
    if polled is None:
        return None
    for p in polled:
        if _is_poll_of(p, cfg):
            _creds_cache[cfg.name] = p.source_credentials
            _dest_cache[cfg.name] = p.credential_destination
            return p
    return None


def _refresh_config(cfg: PipelineConfig, client: APIClient) -> bool:
    """Re-read one pipeline's definition and credentials before a retry.

    By the time a retry fires, the snapshot the run started from is a poll
    interval plus a backoff old, and the pipelines checkout syncs on its
    own ~1-minute cadence. So a save made moments before the run — a fixed
    dataset name, a reconnected OAuth credential — lands on disk *while*
    the attempts are still failing against the stale copy. Re-reading
    turns that into a self-healing second attempt instead of a run that
    fails every attempt against a problem already fixed. Two real runs on
    2026-08-22 lost exactly that race.

    Mutates ``cfg`` in place so the run keeps one config object end to end
    — the caller's span attributes and metrics then describe what actually
    ran. Returns True when anything changed.

    Never fails the run: any problem re-reading leaves ``cfg`` untouched,
    which is precisely the behaviour without this. A definition that has
    vanished from the checkout is one such case — the run in flight belongs
    to the tick that started it, and abandoning it mid-retry would leave it
    unreported.
    """
    try:
        fresh = _reload_definition(cfg.name)
        if fresh is None:
            return False
        if not _same_pipeline(fresh, cfg):
            # The name passed to another pipeline (deleted and created again
            # under it) while this run waited: its file is not this run's.
            logger.warning(
                "Pipeline %s: the file under its name is now another pipeline's "
                "— retrying with the run-start snapshot",
                cfg.name,
            )
            return False
        polled = _repoll(cfg, client)
        if not fresh.has_file_credentials:
            # Same precedence as a tick: git truth wins outright, and only
            # a config without an .age file takes the poll's credentials.
            fresh.source_credentials = (
                polled.source_credentials
                if polled is not None
                else cfg.source_credentials
            )
        # The destination the credentials are checked against comes from the
        # poll either way: a save that moved it lands there before the
        # checkout catches up, and the retry is what crosses that gap.
        fresh.served_destination = (
            polled.credential_destination
            if polled is not None
            else cfg.served_destination
        )

        changed = [
            f.name
            for f in fields(PipelineConfig)
            if f.name not in _RUN_IDENTITY_FIELDS
            and getattr(fresh, f.name) != getattr(cfg, f.name)
        ]
        if not changed:
            return False
        for name in changed:
            setattr(cfg, name, getattr(fresh, name))
    except Exception:
        logger.warning(
            "Pipeline %s: config re-read before retry failed — retrying with "
            "the run-start snapshot",
            cfg.name,
            exc_info=True,
        )
        return False

    # Field NAMES only: "source_credentials changed" is the whole signal
    # and carries nothing secret — the values never leave this process.
    telemetry.add_event(
        "pipeline.config_refreshed",
        {
            telemetry.ATTR_PIPELINE_ID: cfg.id,
            "dlt_worker.config.changed_fields": ",".join(changed),
        },
    )
    logger.info(
        "Pipeline %s: re-read before retry picked up a newer definition (%s)",
        cfg.name,
        ", ".join(changed),
    )
    return True


def _run_with_retry(
    cfg: PipelineConfig,
    local_run_id: str,
    client: APIClient,
    run_started_at: datetime | None = None,
    *,
    cancel: threading.Event | None = None,
) -> PipelineRunReport | None:
    """Run a pipeline with exponential-backoff retries on failure.

    Every retry re-reads the definition and credentials first
    (``_refresh_config``), so a fix that lands mid-run is picked up rather
    than slept through.

    ``run_started_at``, when given, replaces each attempt's own start on the
    report: the run row is one identity across attempts, and the local end
    write keeps the start row's started_at only while the report has none, so
    the report has to carry the run's start for the two stores to agree.

    ``cancel`` (a workflow step's) stops it: a run it stopped is never tried
    again, and a failed attempt once it is set, or the backoff after one when
    it is set meanwhile, ends the run ``cancelled`` too, with that failure in
    its message.

    Returns the final run report."""
    max_attempts = config.PIPELINE_MAX_RETRIES + 1
    report: PipelineRunReport | None = None

    for attempt in range(max_attempts):
        with telemetry.tracer.start_as_current_span(
            "dlt_worker.pipeline.attempt",
            attributes={
                telemetry.ATTR_PIPELINE_NAME: cfg.name,
                telemetry.ATTR_ATTEMPT: attempt + 1,
            },
        ) as attempt_span:
            report = run_pipeline_isolated(cfg, cancel=cancel)
            attempt_span.set_attribute(telemetry.ATTR_STATUS, report.status)
            if report.status not in ("success", "cancelled"):
                attempt_span.set_status(telemetry.error_status(report.error_message))
        telemetry.pipeline_attempts.add(
            1,
            {
                telemetry.ATTR_PIPELINE_NAME: cfg.name,
                telemetry.ATTR_SOURCE_TYPE: cfg.source_type,
                telemetry.ATTR_STATUS: report.status,
            },
        )

        # Always the local id, not just a triggered run's: the run has ONE
        # identity, and the report is an upsert on it. Reporting without an
        # id lets the API mint a second one, which shows the customer two
        # rows for one run wherever the two stores are the same database
        # (a box serving its own workspace plane).
        report.run_id = local_run_id
        report.dlt_name = cfg.dlt_name
        if run_started_at is not None:
            report.started_at = run_started_at.isoformat()

        if (
            report.status not in ("success", "cancelled")
            and cancel is not None
            and cancel.is_set()
        ):
            # Failed with its workflow run cancelled meanwhile (an in-process
            # run, or a failure that beat the cancel to the supervisor): the
            # run was stopped, not failed — whatever attempt it was.
            _cancel_failed_attempt(report, attempt)
        if report.status in ("success", "cancelled") or attempt == max_attempts - 1:
            # Success, stopped by a cancel, or final attempt — record and
            # return.
            _finalize_pipeline_run(report, local_run_id, client)
            return report

        # Intermediate failure — log and wait before retrying.
        delay = config.PIPELINE_RETRY_BASE_DELAY * (2**attempt)
        telemetry.add_event(
            "pipeline.retry",
            {
                telemetry.ATTR_ATTEMPT: attempt + 1,
                "dlt_worker.run.retry_delay_seconds": delay,
            },
        )
        logger.warning(
            "Pipeline %s failed (attempt %d/%d), retrying in %ds: %s",
            cfg.name,
            attempt + 1,
            max_attempts,
            delay,
            report.error_message,
        )

        for _ in range(delay):
            if _shutdown:
                # Shutting down — record the last failure and bail out.
                _finalize_pipeline_run(report, local_run_id, client)
                return report
            if cancel is not None and cancel.is_set():
                _cancel_failed_attempt(report, attempt)
                _finalize_pipeline_run(report, local_run_id, client)
                return report
            time.sleep(1)

        # After the wait, not before it: the backoff is exactly the window
        # in which a just-saved fix reaches the checkout, so re-reading on
        # the far side is what makes the next attempt a different attempt.
        _refresh_config(cfg, client)

    return report


def _cancel_failed_attempt(report: PipelineRunReport, attempt: int) -> None:
    """End a run whose attempt failed while, or before the next attempt,
    its workflow run was cancelled: cancelled, the failure kept in the
    message."""
    telemetry.add_event("pipeline.cancelled", {telemetry.ATTR_ATTEMPT: attempt + 1})
    _cancel_failure(report, f"after attempt {attempt + 1} failed")


def _cancel_failure(
    report: PipelineRunReport | TransformationRunReport, what: str
) -> None:
    report.status = "cancelled"
    report.error_message = (
        f"{CANCELLED_MESSAGE} ({what}: {report.error_message or 'no error message'})"
    )


def _finalize_pipeline_run(
    report: PipelineRunReport, local_run_id: str, client: APIClient
) -> None:
    """Keep the finished run's report, record it locally, report it
    centrally (_deliver_final)."""
    report.run_id = local_run_id
    _deliver_final(
        Entry(
            report_outbox.PIPELINE, report, local=_recorder is not None, central=True
        ),
        client,
    )


def _open_outbox() -> None:
    """Swap the in-memory outbox for the one on the worker's volume, keeping
    anything already in it."""
    global _outbox
    held = _outbox.entries()
    _outbox = ReportOutbox.in_state_dir(config.DLT_STATE_DIR)
    for entry in held:
        _outbox.put(entry)


def _deliver_final(
    entry: Entry, client: APIClient, attempts: int | None = None
) -> tuple[ReportResult | None, ReportResult | None]:
    """Keep a final report, then make the writes it owes.

    The report is in the outbox before anything is tried, so a worker that
    is cut off from both the database and the API (or killed right here)
    still has it, and sends it again later. ``attempts`` is how many times
    the central report is tried now, with short pauses between (default:
    _CENTRAL_REPORT_ATTEMPTS with local-first recording on, else one, the
    legacy behavior). Returns the local and central results, None for a
    write the entry did not owe.
    """
    _outbox.put(entry)
    return _send_entry(entry, client, attempts or _central_attempts())


def _central_attempts() -> int:
    return _CENTRAL_REPORT_ATTEMPTS if _recorder else 1


def _send_entry(
    entry: Entry,
    client: APIClient,
    attempts: int,
    *,
    local: bool = True,
    central: bool = True,
) -> tuple[ReportResult | None, ReportResult | None]:
    """Make the writes an outbox entry still owes (only those allowed by
    ``local``/``central``), then save what it still owes, or remove it."""
    local_result: ReportResult | None = None
    central_result: ReportResult | None = None
    report = entry.report
    if entry.local and local:
        if _recorder is None:
            # Local-first recording was turned off since: nothing to write to.
            entry.local = False
        else:
            if isinstance(report, PipelineRunReport):
                local_result = _as_result(
                    _recorder.record_pipeline_run_end(report.run_id, report)
                )
            elif isinstance(report, TransformationRunReport):
                local_result = _as_result(
                    _recorder.record_transformation_run_end(report.run_id, report)
                )
            # A row the database refuses for good stays as it is: the
            # central report still goes out.
            if local_result is not ReportResult.TRANSIENT:
                entry.local = False
    if entry.central and central:
        central_result = _report_run_central(
            lambda: _send_report(client, report),
            f"{entry.kind} run {entry.run_id}",
            attempts,
        )
        if central_result is ReportResult.REJECTED and isinstance(
            report, WorkflowRunReport
        ):
            _report_rejected(report)
        if central_result is ReportResult.TRANSIENT:
            entry.attempts += 1
        else:
            entry.central = False
    _outbox.save(entry)
    return local_result, central_result


def _send_report(client: APIClient, report: report_outbox.Report) -> ReportResult:
    if isinstance(report, PipelineRunReport):
        return _as_result(client.report_pipeline_run(report))
    if isinstance(report, TransformationRunReport):
        return _as_result(client.report_transformation_run(report))
    return _send_workflow_report(client, report).result


def _as_result(result: object) -> ReportResult:
    """A write's outcome as a ReportResult: anything else answers only
    landed or not, and "not" is worth trying again."""
    if isinstance(result, ReportResult):
        return result
    return ReportResult.DELIVERED if result else ReportResult.TRANSIENT


def _flush_outbox(client: APIClient) -> None:
    """Send the final reports earlier ticks (or the last worker) could not
    deliver, one attempt each, least recently tried first.

    Until the API takes or refuses one, or the database writes it, it stays.
    The first transient miss of a store ends that store's turn for this
    flush: when the database or the API is down, the rest would only fail
    the same way, each after its own timeout. The order is what keeps that
    fair: a report that keeps failing while the API is up (an error the API
    does not call permanent) was just tried, so it goes to the back, and
    the next flush tries the others first.

    Never raises: one entry the worker cannot send (a bug, a file it cannot
    make sense of) must not stop startup or the tick.
    """
    _outbox.prune()
    local, central = True, True
    for entry in _outbox.due():
        if not (local or central) or _shutdown:
            break
        if not ((entry.local and local) or (entry.central and central)):
            continue  # what it owes waits for the store's next turn
        entry.tried_at = time.time()
        try:
            local_result, central_result = _send_entry(
                entry, client, 1, local=local, central=central
            )
        except Exception:
            logger.exception(
                "Could not send the kept final report of %s run %s",
                entry.kind,
                entry.run_id,
            )
            # Counted, so a workflow is not held back by it for good.
            entry.attempts += 1
            continue
        if local_result is ReportResult.TRANSIENT:
            local = False
        if central_result is ReportResult.TRANSIENT:
            central = False
            if (
                entry.kind == report_outbox.WORKFLOW
                and entry.attempts == _WORKFLOW_REPORT_MAX_ATTEMPTS
            ):
                logger.error(
                    "Final report of workflow run %s still undelivered after %d "
                    "attempts — no longer holding its workflow back; still "
                    "sending it",
                    entry.run_id,
                    entry.attempts,
                )
        elif entry.done:
            logger.info(
                "Delivered the kept final report of %s run %s (%s)",
                entry.kind,
                entry.run_id,
                entry.report.status,
            )


def _report_run_central(
    send: Callable[[], ReportResult], desc: str, attempts: int
) -> ReportResult:
    """Report a finished run to the FairTier API, a bounded number of times.

    Short pauses between attempts, never long: the run loop must not block,
    and a report that still misses is kept in the outbox and sent again by
    the next ticks (_flush_outbox). A report the API refuses for good is not
    tried again.
    """
    result = ReportResult.TRANSIENT
    for attempt in range(attempts):
        result = send()
        if result or result is ReportResult.REJECTED:
            return result
        if _shutdown or attempt + 1 == attempts:
            break
        for _ in range(_CENTRAL_REPORT_RETRY_DELAY):
            if _shutdown:
                break
            time.sleep(1)
    telemetry.add_event("central.report_failed", {"dlt_worker.attempts": attempts})
    logger.error(
        "Failed to report final result for %s — kept, sending it again next tick",
        desc,
    )
    return result
