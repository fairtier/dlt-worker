"""One Kubernetes Job per dbt run, in a namespace of its own.

With ``DBT_RUN_MODE=pod`` a dbt run doesn't go to a container next to the
worker but to a pod made for it, in ``DBT_RUN_NAMESPACE`` (workspace-gitops
creates it). That pod has its own NetworkPolicies (the catalog, DNS and HTTPS
to public addresses, nothing else in the cluster), its own memory limit, and a
catalog token that dies with it. The worker's ServiceAccount may create, read
and delete Jobs and read Pods there, and nothing else.

The run child (run_isolation) clones the project and calls build_in_pod: it
creates the Job with a random value only the worker and the pod know, waits
for the pod's address, sends the value and then the checkout over the same
protocol as the dbt container (dbt_runner.py). The parent deletes the Job
when the run ends in any way, and on start deletes what an earlier worker
left (``app=dbt-run``). Without a worker, the Job's deadline and TTL end it.

Plain REST over urllib, on purpose: the API calls are a handful, and the
``kubernetes`` package would cost memory in every run child.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import TYPE_CHECKING, Any

from dlt_worker import config, dbt_runner

if TYPE_CHECKING:
    from collections.abc import Callable

    from dlt_worker.transformation_runner import BuildResult

logger = logging.getLogger(__name__)

_SERVICE_ACCOUNT_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
_TIMEOUT_SECONDS = 30
_PORT = 8090
_LABEL = "app=dbt-run"
# Where the run pod finds its catalog token.
_TOKEN_DIR = "/var/run/catalog"
# The run pod has to listen within this after it runs: its network check
# takes up to 30 s.
_LISTEN_SECONDS = 120
# Kubernetes' lower bound for a projected token.
_MIN_TOKEN_SECONDS = 600
_MAX_REASON_CHARS = 2000
_TTL_SECONDS = 30


class KubeError(RuntimeError):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


class Kube:
    """Just enough of the Kubernetes API, as the worker's ServiceAccount."""

    def __init__(
        self,
        base_url: str = "",
        token_file: str = f"{_SERVICE_ACCOUNT_DIR}/token",
        ca_file: str = f"{_SERVICE_ACCOUNT_DIR}/ca.crt",
    ) -> None:
        if not base_url:
            host = os.environ.get("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc")
            port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
            if ":" in host:
                host = f"[{host}]"
            base_url = f"https://{host}:{port}"
        self.base_url = base_url.rstrip("/")
        self.token_file = token_file
        self.context = (
            ssl.create_default_context(cafile=ca_file)
            if self.base_url.startswith("https:")
            else None
        )

    def call(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        query: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        url = self.base_url + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        # Read every time: the kubelet replaces the token before it expires.
        with open(self.token_file) as f:
            token = f.read().strip()
        request = urllib.request.Request(
            url,
            method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(
                request, timeout=_TIMEOUT_SECONDS, context=self.context
            ) as response:
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as exc:
            try:
                message = str(json.loads(exc.read()).get("message", ""))
            except (ValueError, AttributeError, OSError):
                message = ""
            raise KubeError(
                exc.code,
                f"Kubernetes answered {exc.code} to {method} {path}: {message}"[
                    :_MAX_REASON_CHARS
                ],
            ) from None
        except OSError as exc:
            raise KubeError(0, f"Kubernetes can't be reached: {exc}") from None


def _jobs_path(name: str = "") -> str:
    path = f"/apis/batch/v1/namespaces/{config.DBT_RUN_NAMESPACE}/jobs"
    return f"{path}/{name}" if name else path


def _pods_path() -> str:
    return f"/api/v1/namespaces/{config.DBT_RUN_NAMESPACE}/pods"


def new_job_name() -> str:
    return f"dbt-run-{secrets.token_hex(6)}"


def job_manifest(name: str, nonce: str) -> dict[str, Any]:
    """The Job for one run. Its pod passes Pod Security ``restricted``."""
    timeout = config.TRANSFORMATION_RUN_TIMEOUT_SECONDS
    env = {
        "DBT_RUNNER_ADDR": f"0.0.0.0:{_PORT}",
        "DBT_RUN_NONCE": nonce,
        "DBT_RUN_NETWORK_CHECK": config.DBT_RUN_NETWORK_CHECK,
        "LAKEKEEPER_URL": config.DBT_RUN_LAKEKEEPER_URL,
        "LAKEKEEPER_WAREHOUSE": config.LAKEKEEPER_WAREHOUSE,
        "DBT_CATALOG_TOKEN_FILE": f"{_TOKEN_DIR}/token",
        "DBT_DUCKDB_MEMORY_LIMIT": config.DBT_DUCKDB_MEMORY_LIMIT,
        "DBT_DUCKDB_MAX_TEMP_SIZE": config.DBT_DUCKDB_MAX_TEMP_SIZE,
        "DBT_DUCKDB_THREADS": config.DBT_DUCKDB_THREADS,
        "DBT_S3_UPLOADER_MAX_FILESIZE": config.DBT_S3_UPLOADER_MAX_FILESIZE,
        "DBT_STAGE_CREATE_TABLES": "1" if config.DBT_STAGE_CREATE_TABLES else "0",
        "DBT_ICEBERG_ROW_GROUP_SIZE": config.DBT_ICEBERG_ROW_GROUP_SIZE,
        "PYTHONUNBUFFERED": "1",
    }
    env_list: list[dict[str, Any]] = [{"name": k, "value": v} for k, v in env.items()]
    env_list.append(
        {
            "name": "DBT_RUN_NODE_IP",
            "valueFrom": {"fieldRef": {"fieldPath": "status.hostIP"}},
        }
    )
    labels = {"app": "dbt-run"}
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "labels": labels},
        "spec": {
            "backoffLimit": 0,
            # The backstop for a run the worker no longer watches.
            "activeDeadlineSeconds": timeout + 300,
            # Not 0: the worker reads why a pod ended from its status, and
            # with 0 the TTL controller can delete it first. A finished pod's
            # token works until the pod is gone, so it stays short; the
            # worker deletes the Job at once anyway.
            "ttlSecondsAfterFinished": _TTL_SECONDS,
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "restartPolicy": "Never",
                    "serviceAccountName": config.DBT_RUN_SERVICE_ACCOUNT,
                    "automountServiceAccountToken": False,
                    "enableServiceLinks": False,
                    "terminationGracePeriodSeconds": 5,
                    "securityContext": {
                        "runAsNonRoot": True,
                        "runAsUser": 1001,
                        "runAsGroup": 1001,
                        # The kubelet writes the token 0640 for this group.
                        "fsGroup": 1001,
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "containers": [
                        {
                            "name": "dbt",
                            "image": config.DBT_RUN_IMAGE,
                            "imagePullPolicy": "IfNotPresent",
                            "command": ["python", "-m", "dlt_worker.dbt_runner"],
                            "args": ["--once"],
                            "env": env_list,
                            "ports": [{"containerPort": _PORT, "name": "runner"}],
                            "securityContext": {
                                "allowPrivilegeEscalation": False,
                                "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]},
                            },
                            "resources": {
                                "requests": {
                                    "cpu": config.DBT_RUN_CPU_REQUEST,
                                    "memory": config.DBT_RUN_MEMORY_REQUEST,
                                    "ephemeral-storage": config.DBT_RUN_STORAGE_REQUEST,
                                },
                                "limits": {
                                    "cpu": config.DBT_RUN_CPU_LIMIT,
                                    "memory": config.DBT_RUN_MEMORY_LIMIT,
                                    # /tmp, logs and the writable layer.
                                    "ephemeral-storage": config.DBT_RUN_STORAGE_LIMIT,
                                },
                            },
                            "volumeMounts": [
                                {"name": "tmp", "mountPath": "/tmp"},
                                {
                                    "name": "catalog",
                                    "mountPath": _TOKEN_DIR,
                                    "readOnly": True,
                                },
                            ],
                        }
                    ],
                    "volumes": [
                        # A run's checkout, packages and DuckDB's spill.
                        {
                            "name": "tmp",
                            "emptyDir": {"sizeLimit": config.DBT_RUN_TMP_SIZE},
                        },
                        {
                            "name": "catalog",
                            "projected": {
                                "sources": [
                                    {
                                        "serviceAccountToken": {
                                            "path": "token",
                                            "audience": config.DBT_RUN_TOKEN_AUDIENCE,
                                            # A build keeps the token it starts
                                            # with, so it has to outlast the run.
                                            "expirationSeconds": max(
                                                timeout + 900, _MIN_TOKEN_SECONDS
                                            ),
                                        }
                                    }
                                ]
                            },
                        },
                    ],
                },
            },
        },
    }


def _pod(kube: Kube, name: str) -> dict[str, Any] | None:
    pods = kube.call("GET", _pods_path(), query={"labelSelector": f"job-name={name}"})
    items = pods.get("items") or []
    return items[0] if items else None


def failure_reason(kube: Kube, name: str) -> str:
    """Why the run pod of Job name ended or never ran; empty if it hasn't."""
    pod = _pod(kube, name)
    if pod is None:
        try:
            job = kube.call("GET", _jobs_path(name))
        except KubeError as exc:
            if exc.status == 404:
                return "the run's Job is gone"
            raise
        for condition in (job.get("status") or {}).get("conditions") or []:
            if condition.get("type") == "Failed" and condition.get("status") == "True":
                return _bounded(
                    f"the run pod failed: {condition.get('reason', '')}"
                    f" {condition.get('message', '')}".strip()
                )
        return ""
    status = pod.get("status") or {}
    if status.get("reason") == "Evicted":
        return _bounded(f"the run pod was evicted: {status.get('message', '')}")
    if status.get("reason") == "DeadlineExceeded":
        return "the run pod reached its deadline and was stopped"
    for container in status.get("containerStatuses") or []:
        state = container.get("state") or {}
        if terminated := state.get("terminated"):
            reason = terminated.get("reason", "")
            if reason == "OOMKilled":
                return (
                    "dbt ran out of memory: the run pod's limit is"
                    f" {config.DBT_RUN_MEMORY_LIMIT} (dbtRun.memoryLimit)"
                )
            message = (terminated.get("message") or "").strip()
            if message:
                return _bounded(f"the run pod stopped: {message}")
            if terminated.get("exitCode"):
                return (
                    f"the run pod stopped with exit code {terminated['exitCode']}"
                    f" ({reason})"
                )
            return ""
        waiting = state.get("waiting") or {}
        if waiting.get("reason") in (
            "ErrImagePull",
            "ImagePullBackOff",
            "InvalidImageName",
            "CreateContainerConfigError",
            "CreateContainerError",
        ):
            return _bounded(
                f"the run pod can't start: {waiting['reason']}"
                f" {waiting.get('message', '')}".strip()
            )
    if status.get("phase") == "Failed":
        return _bounded(f"the run pod failed: {status.get('message', '')}".strip())
    return ""


def _bounded(text: str) -> str:
    return text[:_MAX_REASON_CHARS]


def _wait_for_address(kube: Kube, name: str) -> str:
    """The run pod's IP once it runs, or a RuntimeError saying why not."""
    deadline = time.monotonic() + config.DBT_RUN_START_SECONDS
    while True:
        if reason := failure_reason(kube, name):
            raise RuntimeError(reason)
        pod = _pod(kube, name)
        status = (pod or {}).get("status") or {}
        if status.get("phase") == "Running" and status.get("podIP"):
            return status["podIP"]
        if time.monotonic() > deadline:
            why = " ".join(
                f"{c.get('reason', '')}: {c.get('message', '')}"
                for c in status.get("conditions") or []
                if c.get("status") == "False" and c.get("message")
            )
            if pod is None:
                why = (
                    "no pod was created; the namespace's quota or Pod Security"
                    f" may refuse it (kubectl -n {config.DBT_RUN_NAMESPACE}"
                    f" describe job {name})"
                )
            raise RuntimeError(
                _bounded(
                    f"the run pod didn't start within"
                    f" {config.DBT_RUN_START_SECONDS}s: {why}".rstrip(": ")
                )
            )
        time.sleep(1)


def build_in_pod(
    name: str, clone_dir: str, selector: str, log: Callable[[str], None]
) -> BuildResult:
    """Build the checkout in clone_dir in a new run pod, Job name."""
    kube = Kube()
    nonce = secrets.token_hex(32)
    kube.call("POST", _jobs_path(), job_manifest(name, nonce))
    logger.info("dbt runs in pod of Job %s/%s", config.DBT_RUN_NAMESPACE, name)
    address = _wait_for_address(kube, name)
    host = f"[{address}]" if ":" in address else address

    last_check = 0.0

    def ended() -> str:
        nonlocal last_check
        if time.monotonic() - last_check < 2:
            return ""
        last_check = time.monotonic()
        return failure_reason(kube, name)

    try:
        return dbt_runner.build_remotely(
            f"{host}:{_PORT}",
            clone_dir,
            selector,
            log,
            nonce=nonce,
            ended=ended,
            connect_seconds=_LISTEN_SECONDS,
        )
    except RuntimeError as exc:
        # The pod's own status says it better than a closed connection.
        reason = _settled_reason(kube, name)
        if reason:
            raise RuntimeError(reason) from exc
        raise


def _settled_reason(kube: Kube, name: str) -> str:
    """failure_reason, given the kubelet a few seconds to record the end."""
    for _ in range(10):
        try:
            if reason := failure_reason(kube, name):
                return reason
        except KubeError:
            return ""
        time.sleep(1)
    return ""


_DELETE_TRIES = 4


def delete_job(name: str, kube: Kube | None = None) -> None:
    """Delete Job name and its pod. Idempotent; tries again on an API error."""
    kube = kube or Kube()
    for attempt in range(_DELETE_TRIES):
        try:
            kube.call(
                "DELETE",
                _jobs_path(name),
                {
                    "kind": "DeleteOptions",
                    "apiVersion": "v1",
                    "propagationPolicy": "Background",
                },
            )
            return
        except KubeError as exc:
            if exc.status == 404:
                return
            if attempt == _DELETE_TRIES - 1:
                raise
        time.sleep(2**attempt)


def delete_leftovers(kube: Kube | None = None) -> int:
    """Delete every run Job an earlier worker left; how many there were."""
    kube = kube or Kube()
    jobs = kube.call("GET", _jobs_path(), query={"labelSelector": _LABEL})
    names = [item["metadata"]["name"] for item in jobs.get("items") or []]
    for name in names:
        delete_job(name, kube)
    return len(names)
