"""HTTP client for the FairTier API.

Fetches pipeline and transformation configurations and reports run
results. Uses plain HTTP
(requests) rather than gRPC to avoid pulling in a heavy protobuf/grpc
dependency on the Python side.  The FairTier API exposes a Connect
(JSON) endpoint that works with regular HTTP POST + JSON bodies.

Authentication: when OIDC credentials are configured, every call carries a
Casdoor client-credentials bearer token. The FairTier API binds the token's
tenant (the app name in its subject, ``dlt-worker-<slug>``) to the requested
customer slug, so one tenant's worker can never read another's pipeline
configs. The same OIDC app is used for the Lakekeeper catalog.
"""

from __future__ import annotations

import dataclasses
import enum
import json
import logging
import re
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import urlsplit

import requests
from opentelemetry.trace import SpanKind

from dlt_worker import telemetry

logger = logging.getLogger(__name__)

# Refresh the cached token this many seconds before it expires.
_TOKEN_REFRESH_MARGIN = 60


def _rpc_target(url: str) -> tuple[str, str]:
    """Split a Connect endpoint URL into (service, method).

    ``.../pipeline.v1.PipelineService/GetPipelineConfigs`` ->
    ``("pipeline.v1.PipelineService", "GetPipelineConfigs")``. Both halves
    are from a fixed set, so they are safe as metric attributes.
    """
    parts = urlsplit(url).path.rsplit("/", 2)
    if len(parts) < 3:
        return "", parts[-1]
    return parts[-2], parts[-1]


@dataclass
class PipelineConfig:
    # The server's UUID: names run rows and reports. "" when the file carries
    # no ``id:`` and no poll record has told it yet.
    id: str
    # The pipeline's name: its file stem, the key of the worker's per-pipeline
    # state (scheduler state, backoff, credential cache) and of the poll join
    # for a file without ``id:``. Never what a run is matched by: a name passes
    # to another pipeline on a delete and re-create, so the run report,
    # trigger chaining and workflow steps go by the uid (``id``).
    name: str
    source_type: str
    source_config: dict[str, Any]
    source_credentials: dict[str, Any]
    dataset_name: str
    schedule: str | None
    write_disposition: Literal["skip", "append", "replace", "merge"]
    enabled: bool
    merge_strategy: str = ""
    # The name dlt knows the pipeline by: its working directory, the state it
    # restores from the destination (incremental cursors included) and, for a
    # source without a schema of its own, the schema. Fixed when the pipeline
    # is created, so a rename keeps all of that; "" when the file has none
    # (see pipeline_runner.dlt_pipeline_name).
    dlt_name: str = ""
    # What the Console shows: the file's display_name (or legacy name:), ""
    # when it has none. Only a fallback dlt name for a file without dlt_name.
    display_name: str = ""
    trigger_now: bool = False
    pending_run_id: str = ""
    last_run_at: datetime | None = None
    # Files mode: True when source_credentials were decrypted from the
    # pipeline's .credentials.age file in the checkout (git truth). Such a
    # config never falls back to poll/cached credentials.
    has_file_credentials: bool = False
    # Where workspace-api's saved definition sends the credentials, as the
    # poll served it (credential_binding); None when the poll did not say
    # (unreachable, an older API, or a source type with no binding).
    served_destination: Any = None


@dataclass
class PipelineTrigger:
    """What the control-plane poll still carries for one pipeline.

    Not a definition: since the pipelines-as-files Phase 2.5 cleanup the
    checkout is the only source of a pipeline's definition and schedule, and
    GetPipelineConfigs was shrunk to the three things a checkout cannot
    provide — the manual trigger, the credentials of a synthesized
    file_upload pipeline (no .age file exists for those), and the last-run
    watermark that seeds a worker with no local scheduler entry.
    """

    id: str
    # The pipeline's name (its file stem); "" from a workspace-api that does
    # not serve it yet, and then the caller maps ``id`` to a name through the
    # ``id:`` the files still carry.
    name: str = ""
    source_credentials: dict[str, Any] = field(default_factory=dict)
    trigger_now: bool = False
    pending_run_id: str = ""
    last_run_at: datetime | None = None
    # See PipelineConfig.served_destination.
    credential_destination: Any = None
    # The dlt name workspace-api keeps for the pipeline (0.58.0 and later;
    # "" from an older one). A file without ``id:`` is joined to this record
    # by name, and checked against it: a checkout that lags a delete and
    # re-create under the name still holds the old pipeline's file.
    dlt_name: str = ""


@dataclass
class RunWarning:
    """Something a run that succeeded wants the user to know.

    ``code`` is stable snake_case (the Console words known codes itself);
    ``message`` is the English text shown for a code it does not know;
    ``params`` are the values the wording needs (``{"resource": "orders"}``).
    """

    code: str
    message: str
    params: dict[str, str] = field(default_factory=dict)


# workspace-api's normalizeRunWarnings (workspace/run_warnings.go), mirrored:
# the worker writes pipeline_runs directly as well as through the API, and
# both must hold the same thing.
_MAX_RUN_WARNINGS = 100
_MAX_RUN_WARNING_MESSAGE = 2000
_MAX_RUN_WARNING_PARAMS = 20
_MAX_RUN_WARNING_PARAM = 500
_RUN_WARNING_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")


def _truncate(text: str, limit: int) -> str:
    """Go's truncateRunes: at most ``limit`` characters, then an ellipsis."""
    return text if len(text) <= limit else text[:limit] + "\u2026"


def run_warnings_json(warnings: list[RunWarning]) -> list[dict[str, Any]]:
    """Warnings as stored and sent: a code that is not snake_case drops the
    warning, every param becomes a string, the list (100), the params (20,
    in key order), messages (2000) and param keys and values (500
    characters) are bounded, and ``params`` is left out when empty."""
    out: list[dict[str, Any]] = []
    for w in warnings:
        if len(out) == _MAX_RUN_WARNINGS:
            break
        code = w.code if isinstance(w.code, str) else str(w.code)
        if not _RUN_WARNING_CODE.fullmatch(code):
            continue
        params = {str(k): v for k, v in w.params.items()}
        # Go's loop: the cap counts stored keys, and two keys cut to the
        # same 500 characters store one (the later wins).
        bounded: dict[str, str] = {}
        for k in sorted(params):
            if len(bounded) == _MAX_RUN_WARNING_PARAMS:
                break
            v = params[k]
            bounded[_truncate(k, _MAX_RUN_WARNING_PARAM)] = _truncate(
                v if isinstance(v, str) else str(v), _MAX_RUN_WARNING_PARAM
            )
        entry: dict[str, Any] = {
            "code": code,
            "message": _truncate(str(w.message), _MAX_RUN_WARNING_MESSAGE),
        }
        if bounded:
            entry["params"] = bounded
        out.append(entry)
    return out


@dataclass
class PipelineRunReport:
    pipeline_id: str
    status: str  # "running", "success", or "failed"
    started_at: str
    completed_at: str
    rows_loaded: int = 0
    error_message: str = ""
    run_id: str = ""
    warnings: list[RunWarning] = field(default_factory=list)
    # The dlt_name line of the file the run ran from ("" when it has none),
    # sent beside the uid (ReportPipelineRunRequest.dlt_name, workspace-api
    # 0.56.0+). It names the pipeline live or deleted, so a run of a pipeline
    # deleted while it ran lands in that pipeline's history; with an id too,
    # the API refuses a pair that names two pipelines. Never the slug: it
    # passes to another pipeline on a delete and re-create.
    dlt_name: str = ""


@dataclass
class TransformationConfig:
    id: str
    name: str
    repo_url: str  # empty string means the hosted repo (TRANSFORM_REPO_URL)
    repo_ref: str
    git_credentials: dict[str, Any]
    schedule: str | None
    # The uid of the pipeline it runs after: chaining is matched on it, never
    # on the pipeline's slug (triggerAfterPipelineSlug), which passes to a new
    # pipeline when the old one is deleted and one is created under its name.
    trigger_after_pipeline_id: str
    dbt_selector: str
    enabled: bool
    trigger_now: bool = False
    pending_run_id: str = ""
    last_run_at: datetime | None = None
    # Not from the API: the Job a run gets with DBT_RUN_MODE=pod, named by the
    # worker's parent process, which deletes it however the run ends.
    dbt_job_name: str = ""


@dataclass
class TransformationRunReport:
    transformation_id: str
    status: str  # "success" or "failed"
    started_at: str
    completed_at: str
    commit_sha: str = ""
    models_total: int = 0
    models_failed: int = 0
    tests_total: int = 0
    tests_failed: int = 0
    model_results: str = ""  # JSON array of per-node results
    error_message: str = ""
    run_id: str = ""


@dataclass
class WorkflowStepConfig:
    """One step of a workflow, as GetWorkflowConfigs serves it.

    Only a reference: the pipeline's or transformation's own definition comes
    from where a standalone run gets it (the checkout, GetTransformationConfigs)
    and is looked up by ``ref_id``, the target's uid, never by its slug
    (``refSlug``): a slug passes to a new pipeline when the old one is deleted
    and one is created under its name.
    """

    position: int
    kind: str  # "pipeline" or "transformation"
    ref_id: str
    name: str = ""
    ref_enabled: bool = True
    # The step's failure policy: how many times the target runs again after
    # a failed attempt, the delay before the first of those in seconds
    # (doubled before each further one), and "stop" or "continue". A server
    # that predates them sends none: 0, 0 and "stop", what every step did.
    retries: int = 0
    retry_delay_seconds: int = 0
    on_failure: str = "stop"


@dataclass
class WorkflowConfig:
    """A linear workflow: ordered steps, one optional cron schedule."""

    id: str
    name: str
    schedule: str | None
    enabled: bool
    steps: list[WorkflowStepConfig] = field(default_factory=list)
    trigger_now: bool = False
    pending_run_id: str = ""
    # Start of the most recent run that left "pending", whatever its outcome
    # — server-owned, so unlike a pipeline's it already covers failures.
    last_run_at: datetime | None = None
    last_run_status: str = ""


@dataclass
class WorkflowStepRunReport:
    position: int
    kind: str
    ref_id: str
    name: str
    # pending | running | success | failed | skipped | cancelled
    status: str = "pending"
    pipeline_run_id: str = ""
    transformation_run_id: str = ""
    started_at: str = ""
    completed_at: str = ""
    error_message: str = ""
    # The attempt the step is on or ended on: 1 for its first run of the
    # target, 2 for the first retry; 0 for a step that has not started.
    attempt: int = 0
    # The attempts the step is allowed in this run: its retries + 1 in the
    # config the run uses (workspace-api 0.94.0 keeps the first it gets as
    # the run's snapshot; an older one ignores it). 0 = not said.
    max_attempts: int = 0


@dataclass
class WorkflowRunReport:
    run_id: str
    workflow_id: str
    status: str  # running | success | failed | cancelled
    trigger: str  # manual | schedule
    started_at: str
    completed_at: str = ""
    error_message: str = ""
    step_runs: list[WorkflowStepRunReport] = field(default_factory=list)


class ReportResult(enum.Enum):
    """How one run report (pipeline, transformation, workflow) ended — the
    caller's retry decision. The workspace database's end writes answer in
    the same terms (workspace_db).

    Truthy only when delivered, so ``if client.report_workflow_run(r):``
    still reads as "it landed".
    """

    DELIVERED = "delivered"
    # Worth sending the same report again: the server was unreachable or
    # failed (Unavailable, DeadlineExceeded, Internal, Unknown, transport),
    # or the worker's token is wrong (Unauthenticated, PermissionDenied —
    # an operator fix can land any minute).
    TRANSIENT = "transient"
    # The server refused this report for good (InvalidArgument: malformed;
    # NotFound: the workflow is gone or the run id is another workflow's).
    # The same report fails the same way every time.
    REJECTED = "rejected"

    def __bool__(self) -> bool:
        return self is ReportResult.DELIVERED


@dataclass(frozen=True)
class WorkflowReportAnswer:
    """What ReportWorkflowRun answered: how the report ended (``result``)
    and whether the run is to be stopped (``cancel_requested``: a cancel was
    asked for, the run is already cancelled, or the report was dropped as
    late because the run has finished there). False from a workspace-api
    that predates cancel, and for a report that did not land.

    Truthy only when delivered, as ReportResult is.
    """

    result: ReportResult
    cancel_requested: bool = False

    def __bool__(self) -> bool:
        return bool(self.result)


# Connect codes the run reports document as "do not retry".
_PERMANENT_REPORT_CODES = frozenset({"invalid_argument", "not_found"})


def _connect_error(resp: requests.Response) -> tuple[str, str]:
    """(code, message) of a Connect error response.

    Only the JSON body's ``code`` says what the server meant; without one
    (a proxy's error page) Connect maps the HTTP status, and that mapping
    never yields a permanent code (400 is "internal", 404 "unimplemented").
    """
    try:
        body = resp.json()
    except ValueError:
        body = None
    if isinstance(body, dict) and isinstance(body.get("code"), str):
        message = body.get("message")
        return body["code"], message if isinstance(message, str) else ""
    return f"http_{resp.status_code}", ""


@dataclass
class SourceTest:
    """One queued "can this thing read my X?" probe, claimed from the API.

    Config and credentials arrive in exactly the shape a run would receive
    them — a Google connection reference is already resolved server-side —
    so the probe exercises the same thing the run will.
    """

    id: str
    source_type: str
    source_config: dict[str, Any]
    source_credentials: dict[str, Any]


@dataclass
class SourceTestReport:
    id: str
    status: str  # "success" or "failed"
    message: str
    details: list[str] = field(default_factory=list)


@dataclass
class APIClient:
    base_url: str
    customer_slug: str
    oidc_token_url: str = ""
    oidc_client_id: str = ""
    oidc_client_secret: str = ""
    timeout: int = 30
    _session: requests.Session = field(default_factory=requests.Session, repr=False)
    _healthy: bool = field(default=True, repr=False)
    _last_error: str = field(default="", repr=False)
    _last_check_at: str = field(default="", repr=False)
    _token: str = field(default="", repr=False)
    _token_expires_at: float = field(default=0.0, repr=False)
    _workflows_unsupported_logged: bool = field(default=False, repr=False)

    def for_thread(self) -> APIClient:
        """A client for another thread: the same API and credentials, an HTTP
        session and token cache of its own, so the two threads share no
        state requests does not promise is thread-safe."""
        return dataclasses.replace(
            self, _session=requests.Session(), _token="", _token_expires_at=0.0
        )

    def close(self) -> None:
        """Close the HTTP session (a for_thread client, once its thread ends)."""
        self._session.close()

    @property
    def auth_enabled(self) -> bool:
        """Whether FairTier API calls carry a bearer token."""
        return bool(
            self.oidc_token_url and self.oidc_client_id and self.oidc_client_secret
        )

    def _get_token(self) -> str:
        """Return a cached client-credentials token, fetching when stale."""
        if self._token and time.monotonic() < self._token_expires_at:
            return self._token

        # Traced because "the worker went quiet" is as often a broken OIDC
        # app as it is a broken API. requests keeps neither headers nor the
        # form body (the client secret) in its exception messages, so the
        # default exception recording is safe here.
        with telemetry.tracer.start_as_current_span(
            "dlt_worker.oidc.token",
            kind=SpanKind.CLIENT,
            attributes={"server.address": urlsplit(self.oidc_token_url).hostname or ""},
        ):
            resp = self._session.post(
                self.oidc_token_url,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.oidc_client_id,
                    "client_secret": self.oidc_client_secret,
                },
                timeout=self.timeout,
            )
            resp.raise_for_status()
            # Re-raise parse failures (non-JSON body, missing access_token) as
            # RequestException so callers' "central unreachable" degradation
            # paths handle them instead of a raw traceback losing the tick.
            try:
                data = resp.json()
                token = data["access_token"]
                expires_in = int(data.get("expires_in", 3600))
            except (ValueError, KeyError, TypeError) as e:
                raise requests.RequestException(
                    f"OIDC token response malformed: {type(e).__name__}"
                ) from e
        self._token = token
        self._token_expires_at = time.monotonic() + max(
            expires_in - _TOKEN_REFRESH_MARGIN, 30
        )
        return self._token

    def _post(self, url: str, payload: dict[str, Any]) -> requests.Response:
        """POST JSON with bearer auth when configured.

        Retries once with a fresh token on 401 (token revoked/expired early,
        e.g. after a Casdoor credential rotation).

        Every control plane call funnels through here, so this is also where
        they are traced and counted — one CLIENT span and one duration
        sample per call, method and status code as attributes.
        """
        service, method = _rpc_target(url)
        started = time.monotonic()
        status_code = 0

        with telemetry.tracer.start_as_current_span(
            f"{service}/{method}" if service else method,
            kind=SpanKind.CLIENT,
            attributes={
                "rpc.system": "connect_rpc",
                "rpc.service": service,
                "rpc.method": method,
                "server.address": urlsplit(url).hostname or "",
            },
        ) as span:
            try:
                headers = {"Content-Type": "application/json"}
                if self.auth_enabled:
                    headers["Authorization"] = f"Bearer {self._get_token()}"

                resp = self._session.post(
                    url, json=payload, timeout=self.timeout, headers=headers
                )
                if resp.status_code == 401 and self.auth_enabled:
                    span.add_event("auth.token_refreshed")
                    self._token = ""
                    self._token_expires_at = 0.0
                    headers["Authorization"] = f"Bearer {self._get_token()}"
                    resp = self._session.post(
                        url, json=payload, timeout=self.timeout, headers=headers
                    )
                status_code = resp.status_code
                span.set_attribute("http.response.status_code", status_code)
                return resp
            finally:
                # Counted on the way out so a transport failure (no
                # response, status 0) is counted too — that is the shape a
                # central outage takes.
                telemetry.api_requests.add(
                    1,
                    {
                        "rpc.method": method,
                        "http.response.status_code": status_code,
                    },
                )
                telemetry.api_request_duration.record(
                    time.monotonic() - started, {"rpc.method": method}
                )

    def health_status(self) -> tuple[bool, dict[str, Any]]:
        """Return health status and details dict."""
        return self._healthy, {
            "healthy": self._healthy,
            "last_error": self._last_error,
            "last_check_at": self._last_check_at,
        }

    def _mark_healthy(self) -> None:
        self._healthy = True
        self._last_error = ""
        self._last_check_at = datetime.now(UTC).isoformat()

    def _mark_unhealthy(self, err: Exception) -> None:
        self._healthy = False
        self._last_error = str(err)
        self._last_check_at = datetime.now(UTC).isoformat()

    def try_get_pipeline_triggers(self) -> list[PipelineTrigger] | None:
        """Fetch the poll's per-pipeline triggers, or None when the FairTier
        API is unreachable.

        The None is the point: scheduling comes from the checkout, so the
        caller must tell "the control plane says there is nothing pending"
        apart from "the control plane did not answer" — the first prunes
        cached credentials, the second must not.

        A 200 with a non-JSON body (proxy error page, truncated response)
        counts as unreachable; one malformed record is skipped so the rest
        still run — a garbage-returning control plane must degrade exactly
        like an unreachable one, never halt scheduling.
        """
        url = f"{self.base_url}/pipeline.v1.PipelineService/GetPipelineConfigs"
        try:
            resp = self._post(url, {"customerSlug": self.customer_slug})
            resp.raise_for_status()
            data = resp.json()
            pipelines = data.get("pipelines", [])
            if not isinstance(pipelines, list):
                raise ValueError("'pipelines' is not a list")
        except (requests.RequestException, ValueError) as e:
            logger.exception("Failed to fetch pipeline configs")
            self._mark_unhealthy(e)
            return None

        self._mark_healthy()

        configs = []
        for p in pipelines:
            try:
                configs.append(_parse_trigger_record(p))
            except Exception:
                logger.warning(
                    "Skipping malformed pipeline record (id=%s)",
                    p.get("id", "?") if isinstance(p, dict) else "?",
                    exc_info=True,
                )
        return configs

    def get_transformation_configs(self) -> list[TransformationConfig]:
        """Fetch all dbt transformation configs for this customer.

        Deliberately does not touch health status: transformations are
        optional, and a FairTier API without the TransformationService yet
        must not flip the pod unready while pipelines still work.
        """
        url = (
            f"{self.base_url}"
            "/transformation.v1.TransformationService/GetTransformationConfigs"
        )
        try:
            resp = self._post(url, {"customerSlug": self.customer_slug})
            resp.raise_for_status()
            data = resp.json()
            transformations = data.get("transformations", [])
            if not isinstance(transformations, list):
                raise ValueError("'transformations' is not a list")
        except (requests.RequestException, ValueError):
            logger.warning("Failed to fetch transformation configs", exc_info=True)
            return []

        configs = []
        for t in transformations:
            try:
                configs.append(_parse_transformation_record(t))
            except Exception:
                logger.warning(
                    "Skipping malformed transformation record (id=%s)",
                    t.get("id", "?") if isinstance(t, dict) else "?",
                    exc_info=True,
                )
        return configs

    def report_transformation_run(
        self, report: TransformationRunReport
    ) -> ReportResult:
        """Report the result of a transformation run back to FairTier API.

        DELIVERED, TRANSIENT (worth sending again) or REJECTED (InvalidArgument,
        NotFound: the transformation is gone or is another workspace's, and
        sending it again fails the same way). Only DELIVERED is truthy.
        """
        url = (
            f"{self.base_url}"
            "/transformation.v1.TransformationService/ReportTransformationRun"
        )
        try:
            resp = self._post(
                url,
                {
                    "transformationId": report.transformation_id,
                    "status": report.status,
                    "startedAt": report.started_at,
                    "completedAt": report.completed_at,
                    "commitSha": report.commit_sha,
                    "modelsTotal": report.models_total,
                    "modelsFailed": report.models_failed,
                    "testsTotal": report.tests_total,
                    "testsFailed": report.tests_failed,
                    "modelResults": report.model_results,
                    "errorMessage": report.error_message,
                    "runId": report.run_id,
                },
            )
            if resp.status_code >= 400:
                code, message = _connect_error(resp)
                if code in _PERMANENT_REPORT_CODES:
                    logger.error(
                        "FairTier API rejected the report of transformation run "
                        "%s (transformation %s) as %s: %s — not retrying it",
                        report.run_id,
                        report.transformation_id,
                        code,
                        message or "no message",
                    )
                    return ReportResult.REJECTED
            resp.raise_for_status()
            return ReportResult.DELIVERED
        except requests.RequestException:
            logger.exception(
                "Failed to report transformation run for %s", report.transformation_id
            )
            return ReportResult.TRANSIENT

    def get_workflow_configs(self) -> list[WorkflowConfig]:
        """Fetch this customer's workflows (enabled ones, plus disabled ones
        with a pending manual run).

        Like transformations, deliberately does not touch health status, and
        never raises: workflows are optional. A workspace-api that predates
        workflows answers 404 (Connect: unimplemented) — that is "no
        workflows", logged once rather than every tick.
        """
        url = f"{self.base_url}/workflow.v1.WorkflowService/GetWorkflowConfigs"
        try:
            resp = self._post(url, {"customerSlug": self.customer_slug})
            if resp.status_code in (404, 501):
                if not self._workflows_unsupported_logged:
                    logger.info(
                        "FairTier API does not serve workflows (HTTP %d) — "
                        "running none until it does",
                        resp.status_code,
                    )
                    self._workflows_unsupported_logged = True
                return []
            resp.raise_for_status()
            data = resp.json()
            workflows = data.get("workflows", [])
            if not isinstance(workflows, list):
                raise ValueError("'workflows' is not a list")
        except (requests.RequestException, ValueError):
            logger.warning("Failed to fetch workflow configs", exc_info=True)
            return []
        self._workflows_unsupported_logged = False

        configs = []
        for w in workflows:
            try:
                configs.append(_parse_workflow_record(w))
            except Exception:
                logger.warning(
                    "Skipping malformed workflow record (id=%s)",
                    w.get("id", "?") if isinstance(w, dict) else "?",
                    exc_info=True,
                )
        return configs

    def report_workflow_run(self, report: WorkflowRunReport) -> WorkflowReportAnswer:
        """Report a workflow run's state — every step, every time.

        The API upserts on run_id (steps on run_id + position), so repeating a
        report is harmless. The answer's ``result`` is DELIVERED, TRANSIENT
        (worth repeating) or REJECTED (the server refused this report for
        good — see ReportResult), and its ``cancel_requested`` whether the
        run is to be stopped; only a delivered answer is truthy. Never
        raises, and never touches health status.
        """
        url = f"{self.base_url}/workflow.v1.WorkflowService/ReportWorkflowRun"
        try:
            resp = self._post(
                url,
                {
                    "runId": report.run_id,
                    "workflowId": report.workflow_id,
                    "status": report.status,
                    "trigger": report.trigger,
                    "startedAt": report.started_at,
                    "completedAt": report.completed_at,
                    "errorMessage": report.error_message,
                    "stepRuns": [
                        {
                            "position": s.position,
                            "kind": s.kind,
                            "refId": s.ref_id,
                            "name": s.name,
                            "status": s.status,
                            "pipelineRunId": s.pipeline_run_id,
                            "transformationRunId": s.transformation_run_id,
                            "startedAt": s.started_at,
                            "completedAt": s.completed_at,
                            "errorMessage": s.error_message,
                            "attempt": s.attempt,
                            "maxAttempts": s.max_attempts,
                        }
                        for s in report.step_runs
                    ],
                },
            )
        except requests.RequestException:
            logger.warning(
                "Failed to report workflow run %s (workflow %s)",
                report.run_id,
                report.workflow_id,
                exc_info=True,
            )
            return WorkflowReportAnswer(ReportResult.TRANSIENT)
        if resp.status_code < 400:
            return WorkflowReportAnswer(
                ReportResult.DELIVERED, _cancel_requested(resp, report.run_id)
            )
        code, message = _connect_error(resp)
        if code in _PERMANENT_REPORT_CODES:
            logger.error(
                "FairTier API rejected the report of workflow run %s "
                "(workflow %s) as %s: %s — not retrying it",
                report.run_id,
                report.workflow_id,
                code,
                message or "no message",
            )
            return WorkflowReportAnswer(ReportResult.REJECTED)
        logger.warning(
            "Failed to report workflow run %s (workflow %s): %s %s",
            report.run_id,
            report.workflow_id,
            code,
            message,
        )
        return WorkflowReportAnswer(ReportResult.TRANSIENT)

    def get_pending_source_tests(self) -> list[SourceTest]:
        """Claim this customer's queued source tests.

        Claiming happens server-side in the same statement as the read, so
        two overlapping polls cannot probe one test twice — with a database
        password, twice is how an account gets locked out.

        Deliberately does not touch health status: source tests are a
        convenience, and a FairTier API too old to serve them (404/501) must
        not flip the pod unready while pipelines still run.
        """
        url = f"{self.base_url}/pipeline.v1.PipelineService/GetPendingSourceTests"
        try:
            resp = self._post(url, {"customerSlug": self.customer_slug})
            resp.raise_for_status()
            data = resp.json()
            tests = data.get("tests", [])
            if not isinstance(tests, list):
                raise ValueError("'tests' is not a list")
        except (requests.RequestException, ValueError):
            logger.debug("Failed to fetch source tests", exc_info=True)
            return []

        out = []
        for t in tests:
            try:
                out.append(_parse_source_test(t))
            except Exception:
                logger.warning(
                    "Skipping malformed source test (id=%s)",
                    t.get("id", "?") if isinstance(t, dict) else "?",
                    exc_info=True,
                )
        return out

    def report_source_test(self, report: SourceTestReport) -> bool:
        """Report a probe's outcome. Returns True on success."""
        url = f"{self.base_url}/pipeline.v1.PipelineService/ReportSourceTest"
        try:
            resp = self._post(
                url,
                {
                    "id": report.id,
                    "status": report.status,
                    "message": report.message,
                    "details": report.details,
                },
            )
            resp.raise_for_status()
            return True
        except requests.RequestException:
            logger.exception("Failed to report source test %s", report.id)
            return False

    def report_pipeline_run(self, report: PipelineRunReport) -> ReportResult:
        """Report the result of a pipeline run back to FairTier API.

        DELIVERED when it landed, REJECTED when the API refused it for good
        (InvalidArgument, NotFound: sending it again fails the same way), and
        TRANSIENT when it is worth sending again; only DELIVERED is truthy.
        NotFound is what a run gets
        whose dlt_name is not its uid's pipeline's: it ran from a file that is
        not that pipeline's, and stays in the worker's own record only.
        """
        url = f"{self.base_url}/pipeline.v1.PipelineService/ReportPipelineRun"
        payload: dict[str, Any] = {
            "pipelineId": report.pipeline_id,
            "status": report.status,
            "startedAt": report.started_at,
            "completedAt": report.completed_at,
            "rowsLoaded": report.rows_loaded,
            "errorMessage": report.error_message,
            "runId": report.run_id,
        }
        # Beside the uid, never instead of it (see PipelineRunReport.dlt_name).
        # An API before 0.56.0 discards the unknown field and goes by the id.
        if report.dlt_name:
            payload["dltName"] = report.dlt_name
        warnings = run_warnings_json(report.warnings)
        if warnings:
            payload["warnings"] = warnings
        # An API older than the warnings field still takes the report: the
        # Connect JSON codec discards unknown fields.
        try:
            resp = self._post(url, payload)
            if resp.status_code >= 400:
                code, message = _connect_error(resp)
                if code in _PERMANENT_REPORT_CODES:
                    # The API answered: it is healthy, the report is not.
                    self._mark_healthy()
                    logger.error(
                        "FairTier API rejected the report of pipeline run %s "
                        "(pipeline %s, dlt_name %s) as %s: %s — not retrying it",
                        report.run_id,
                        report.pipeline_id,
                        report.dlt_name or "none",
                        code,
                        message or "no message",
                    )
                    return ReportResult.REJECTED
            resp.raise_for_status()
            self._mark_healthy()
            return ReportResult.DELIVERED
        except requests.RequestException as e:
            logger.exception("Failed to report pipeline run for %s", report.pipeline_id)
            self._mark_unhealthy(e)
            return ReportResult.TRANSIENT


# proto3 JSON (Connect's default protojson codec) omits every zero-valued
# scalar — "" for a string, false for a bool, 0 for a number — and a parser
# must also accept an explicit null as that zero value. So an absent field IS
# its zero value: a default of True for an omitted bool turns every false
# into true. Read scalars through these two helpers, never ``.get(k, True)``.


def _str(record: dict[str, Any], key: str) -> str:
    """A proto3 string field: absent or null is "". Any other non-string
    raises — the record is malformed, and the caller skips it."""
    value = record.get(key)
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError(f"{key!r} is not a string")
    return value


def _bool(record: dict[str, Any], key: str) -> bool:
    """A proto3 bool field: absent or null is False (proto3 omits false).
    Any other non-bool raises, as for ``_str``."""
    value = record.get(key)
    if value is None:
        return False
    if not isinstance(value, bool):
        raise TypeError(f"{key!r} is not a bool")
    return value


def _int(record: dict[str, Any], key: str) -> int:
    """A proto3 int32 field: absent or null is 0. protojson writes int32 as a
    JSON number but parsers also accept a decimal string, so both are read;
    anything else (a bool, a fraction) raises, as for ``_str``."""
    value = record.get(key)
    if value is None:
        return 0
    if isinstance(value, bool):
        raise TypeError(f"{key!r} is not an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        return int(value)  # ValueError on garbage — malformed, skipped
    raise TypeError(f"{key!r} is not an integer")


def _required_str(record: dict[str, Any], key: str) -> str:
    """A string field that identifies something: proto3 omits it only when
    it is empty, and empty is a malformed record."""
    value = _str(record, key)
    if not value:
        raise ValueError(f"{key!r} is missing or empty")
    return value


def _parse_source_test(t: dict[str, Any]) -> SourceTest:
    return SourceTest(
        id=t["id"],
        source_type=_str(t, "sourceType"),
        source_config=_json_object(t.get("sourceConfig")),
        source_credentials=_json_object(t.get("sourceCredentials")),
    )


def _json_object(raw: Any) -> dict[str, Any]:
    """Parse a JSON-string field into an object; anything else is empty.

    The wire carries these as strings (they are free-form per source type),
    and a null, an empty string and a JSON array all mean the same thing
    here: nothing this probe can use.
    """
    if not raw:
        return {}
    value = json.loads(raw) if isinstance(raw, str) else raw
    return value if isinstance(value, dict) else {}


def _parse_last_run_at(record: dict[str, Any]) -> datetime | None:
    last_run_at_str = _str(record, "lastRunAt")
    if not last_run_at_str:
        return None
    return datetime.fromisoformat(last_run_at_str)


def _parse_trigger_record(p: dict[str, Any]) -> PipelineTrigger:
    """Map one API pipeline record to a PipelineTrigger. Raises on malformed
    input — the caller skips the record and keeps the rest.

    Definition fields a pre-0.9.0 response may still carry are ignored
    rather than rejected: an older control plane must degrade to "triggers
    only", not to "every record is malformed".
    """
    source_credentials = _str(p, "sourceCredentials")
    return PipelineTrigger(
        id=p["id"],
        name=_str(p, "pipelineSlug"),
        source_credentials=json.loads(source_credentials) if source_credentials else {},
        trigger_now=_bool(p, "triggerNow"),
        pending_run_id=_str(p, "pendingRunId"),
        last_run_at=_parse_last_run_at(p),
        credential_destination=_parse_destination(_str(p, "credentialDestination")),
        dlt_name=_str(p, "dltName"),
    )


def _parse_destination(raw: str) -> Any:
    """The served destination: a dict, None when there is none, or the raw
    text when it does not parse, which credential_binding then refuses as
    malformed instead of dropping the whole record (and with it the check)."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def _cancel_requested(resp: requests.Response, run_id: str) -> bool:
    """ReportWorkflowRunResponse.cancel_requested of a delivered report.

    proto3 omits false, and a workspace-api before cancel answers ``{}``: both
    read as False. A body that is no JSON object (a proxy's page) is not the
    API's answer, so it says nothing either, logged.
    """
    try:
        body = resp.json()
        if not isinstance(body, dict):
            raise TypeError("the answer is not a JSON object")
        return _bool(body, "cancelRequested")
    except (ValueError, TypeError):
        logger.warning(
            "Could not read the answer to the report of workflow run %s — "
            "taking it as no cancel",
            run_id,
            exc_info=True,
        )
        return False


# A step's failure policy, as workspace-api bounds it (WorkflowStep): a value
# outside is clamped, so a bad record cannot make a step retry for ever.
_MAX_STEP_RETRIES = 5
_MAX_STEP_RETRY_DELAY = 3600


def _on_failure(record: dict[str, Any]) -> str:
    """A step's ``onFailure``: "continue", or "stop" for anything else ("" from
    a server that predates it): stopping is what every step did before."""
    return "continue" if _str(record, "onFailure") == "continue" else "stop"


def _parse_workflow_record(w: dict[str, Any]) -> WorkflowConfig:
    """Map one API workflow record to a WorkflowConfig. Raises on malformed
    input — the caller skips the record and keeps the rest.

    Every scalar goes through the proto3 helpers: the server omits zero
    values (position 0, refEnabled/enabled/triggerNow false, empty strings),
    and an explicit null means the same. ``id``, a step's ``kind`` and
    ``refId`` are required — empty, they identify nothing.
    """
    raw_steps = w.get("steps")
    if raw_steps is None:
        raw_steps = []
    if not isinstance(raw_steps, list):
        raise TypeError("'steps' is not a list")
    steps = [
        WorkflowStepConfig(
            position=_int(s, "position"),
            kind=_required_str(s, "kind"),
            ref_id=_required_str(s, "refId"),
            name=_str(s, "name"),
            ref_enabled=_bool(s, "refEnabled"),
            retries=min(max(_int(s, "retries"), 0), _MAX_STEP_RETRIES),
            retry_delay_seconds=min(
                max(_int(s, "retryDelaySeconds"), 0), _MAX_STEP_RETRY_DELAY
            ),
            on_failure=_on_failure(s),
        )
        for s in raw_steps
    ]
    steps.sort(key=lambda s: s.position)
    return WorkflowConfig(
        id=_required_str(w, "id"),
        name=_str(w, "name"),
        schedule=_str(w, "schedule") or None,
        enabled=_bool(w, "enabled"),
        steps=steps,
        trigger_now=_bool(w, "triggerNow"),
        pending_run_id=_str(w, "pendingRunId"),
        last_run_at=_parse_last_run_at(w),
        last_run_status=_str(w, "lastRunStatus"),
    )


def _parse_transformation_record(t: dict[str, Any]) -> TransformationConfig:
    """Map one API transformation record to a TransformationConfig. Raises on
    malformed input — the caller skips the record and keeps the rest.

    ``id`` and ``name`` are required: proto3 omits them only when empty, and
    an empty id or name is a malformed record.
    """
    git_credentials = _str(t, "gitCredentials")
    return TransformationConfig(
        id=t["id"],
        name=t["name"],
        repo_url=_str(t, "repoUrl"),
        repo_ref=_str(t, "repoRef") or "main",
        git_credentials=json.loads(git_credentials) if git_credentials else {},
        schedule=_str(t, "schedule") or None,
        trigger_after_pipeline_id=_str(t, "triggerAfterPipelineId"),
        dbt_selector=_str(t, "dbtSelector"),
        enabled=_bool(t, "enabled"),
        trigger_now=_bool(t, "triggerNow"),
        pending_run_id=_str(t, "pendingRunId"),
        last_run_at=_parse_last_run_at(t),
    )
