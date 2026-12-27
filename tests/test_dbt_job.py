"""A Job per dbt run: the manifest, the run over a fake Kubernetes API with a
real one-shot runner, the reasons a run pod ended, and the cleanup."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pytest

from dlt_worker import config, dbt_job, run_isolation
from dlt_worker.api_client import TransformationConfig, TransformationRunReport

FAKE_DBT = """#!/bin/sh
here=$(dirname "$0")
echo "$@" >> "$here/args"
mkdir -p "repo/target"
cat > "repo/target/run_results.json" <<JSON
{"results": [{"unique_id": "model.p.m", "status": "success", "execution_time": 1,
  "message": ""}]}
JSON
"""


@pytest.fixture(autouse=True)
def pod_config(monkeypatch: pytest.MonkeyPatch) -> None:
    values = {
        "DBT_RUN_MODE": "pod",
        "DBT_RUN_NAMESPACE": "fairtier-transform",
        "DBT_RUN_IMAGE": "ghcr.io/fairtier/dlt-worker:test",
        "DBT_RUN_SERVICE_ACCOUNT": "dbt-run",
        "DBT_RUN_TOKEN_AUDIENCE": "lakekeeper.fairtier-system.svc",
        "DBT_RUN_LAKEKEEPER_URL": "http://lakekeeper.fairtier-system.svc:8181",
        "DBT_RUN_MEMORY_LIMIT": "576Mi",
        "DBT_RUN_NETWORK_CHECK": "postgresql.fairtier-system:5432",
        "DBT_RUN_START_SECONDS": 3,
        "TRANSFORMATION_RUN_TIMEOUT_SECONDS": 7200,
        "DBT_DUCKDB_MEMORY_LIMIT": "192MB",
    }
    for name, value in values.items():
        monkeypatch.setattr(config, name, value)


# --- the manifest ---


def _pod_spec(manifest: dict[str, Any]) -> dict[str, Any]:
    return manifest["spec"]["template"]["spec"]


def test_the_job_runs_once_and_ends_by_itself() -> None:
    job = dbt_job.job_manifest("dbt-run-x", "n" * 64)
    assert job["metadata"] == {"name": "dbt-run-x", "labels": {"app": "dbt-run"}}
    spec = job["spec"]
    assert spec["backoffLimit"] == 0
    assert spec["ttlSecondsAfterFinished"] == 30
    assert spec["activeDeadlineSeconds"] == 7200 + 300
    assert _pod_spec(job)["restartPolicy"] == "Never"


def test_the_pod_meets_pod_security_restricted() -> None:
    pod = _pod_spec(dbt_job.job_manifest("dbt-run-x", "n" * 64))
    assert pod["securityContext"]["runAsNonRoot"] is True
    assert pod["securityContext"]["seccompProfile"] == {"type": "RuntimeDefault"}
    (container,) = pod["containers"]
    assert container["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }
    assert {v["name"] for v in pod["volumes"]} == {"tmp", "catalog"}
    assert all(
        {"emptyDir"} == set(v) - {"name"} or "projected" in v for v in pod["volumes"]
    )
    assert "hostNetwork" not in pod and "hostPID" not in pod


def test_the_pod_has_only_its_catalog_token() -> None:
    pod = _pod_spec(dbt_job.job_manifest("dbt-run-x", "n" * 64))
    assert pod["serviceAccountName"] == "dbt-run"
    assert pod["automountServiceAccountToken"] is False
    assert pod["enableServiceLinks"] is False
    (catalog,) = [v for v in pod["volumes"] if v["name"] == "catalog"]
    (source,) = catalog["projected"]["sources"]
    assert source["serviceAccountToken"] == {
        "path": "token",
        "audience": "lakekeeper.fairtier-system.svc",
        "expirationSeconds": 7200 + 900,
    }
    env = {e["name"]: e.get("value") for e in pod["containers"][0]["env"]}
    assert env["DBT_CATALOG_TOKEN_FILE"] == "/var/run/catalog/token"
    assert env["LAKEKEEPER_URL"] == "http://lakekeeper.fairtier-system.svc:8181"
    assert env["DBT_RUN_NONCE"] == "n" * 64
    assert env["DBT_RUN_NETWORK_CHECK"] == "postgresql.fairtier-system:5432"
    assert env["DBT_DUCKDB_MEMORY_LIMIT"] == "192MB"
    assert not {n for n in env if n.startswith(("OIDC", "AWS", "PG", "WORKSPACE"))}
    assert pod["containers"][0]["resources"]["limits"]["memory"] == "576Mi"


def test_job_names_differ() -> None:
    names = {dbt_job.new_job_name() for _ in range(50)}
    assert len(names) == 50
    assert all(n.startswith("dbt-run-") and len(n) <= 63 for n in names)


# --- a fake Kubernetes API, with a real runner as the "pod" ---


class FakeKube:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.jobs: dict[str, dict[str, Any]] = {}
        self.deleted: list[str] = []
        self.requests: list[tuple[str, str, str]] = []
        self.pod_status: dict[str, Any] | None = None
        self.start_runner = True
        self.runner: subprocess.Popen[bytes] | None = None
        self.port = 0
        token = root / "token"
        token.write_text("worker-token\n")
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                pass

            def _answer(self, status: int, body: dict[str, Any]) -> None:
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self) -> None:
                fake.requests.append(("GET", self.path, self.headers["Authorization"]))
                if "/pods" in self.path:
                    items = []
                    if fake.jobs and fake.pod_status is not None:
                        items = [{"status": fake.pod_status}]
                    self._answer(200, {"items": items})
                elif self.path.split("?")[0].endswith("/jobs"):
                    self._answer(
                        200,
                        {"items": [{"metadata": {"name": n}} for n in fake.jobs]},
                    )
                else:
                    name = self.path.rsplit("/", 1)[1]
                    if name in fake.jobs:
                        self._answer(200, fake.jobs[name])
                    else:
                        self._answer(404, {"message": "not found"})

            def do_POST(self) -> None:
                fake.requests.append(("POST", self.path, self.headers["Authorization"]))
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.jobs[body["metadata"]["name"]] = body
                if fake.start_runner:
                    fake.start(body)
                self._answer(201, body)

            def do_DELETE(self) -> None:
                fake.requests.append(
                    ("DELETE", self.path, self.headers["Authorization"])
                )
                name = self.path.rsplit("/", 1)[1]
                fake.deleted.append(name)
                if fake.jobs.pop(name, None) is None:
                    self._answer(404, {"message": "not found"})
                else:
                    self._answer(200, {})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.kube = dbt_job.Kube(
            f"http://127.0.0.1:{self.server.server_address[1]}", str(token)
        )

    def start(self, job: dict[str, Any]) -> None:
        """What the kubelet would do: run the container with its env."""
        container = job["spec"]["template"]["spec"]["containers"][0]
        env = {e["name"]: e["value"] for e in container["env"] if "value" in e}
        bin_dir = self.root / "bin"
        bin_dir.mkdir(exist_ok=True)
        (bin_dir / "dbt").write_text(FAKE_DBT)
        (bin_dir / "dbt").chmod(0o755)
        tmp = self.root / "pod-tmp"
        tmp.mkdir(exist_ok=True)
        env.update(
            DBT_RUNNER_ADDR=f"127.0.0.1:{self.port}",
            DBT_RUN_NETWORK_CHECK="off",
            DBT_CATALOG_TOKEN_FILE="",
            PATH=f"{bin_dir}:{os.environ['PATH']}",
            TMPDIR=str(tmp),
            DBT_RUN_TERMINATION_LOG=str(self.root / "termination-log"),
        )
        self.runner = subprocess.Popen(
            [sys.executable, "-m", "dlt_worker.dbt_runner", *container["args"]],
            env=env,
        )
        self.pod_status = {"phase": "Running", "podIP": "127.0.0.1"}

    def close(self) -> None:
        self.server.shutdown()
        if self.runner and self.runner.poll() is None:
            self.runner.kill()
        if self.runner:
            self.runner.wait()


@pytest.fixture
def kube(tmp_path: Path) -> Iterator[FakeKube]:
    fake = FakeKube(tmp_path)
    with socket.create_server(("127.0.0.1", 0)) as free:
        fake.port = free.getsockname()[1]
    with (
        patch.object(dbt_job, "Kube", lambda: fake.kube),
        patch.object(dbt_job, "_PORT", fake.port),
    ):
        yield fake
    fake.close()


def _repo(tmp_path: Path) -> str:
    repo = tmp_path / "repo-src"
    repo.mkdir()
    (repo / "dbt_project.yml").write_text("name: p\n")
    return str(repo)


def test_a_run_is_built_in_its_pod(kube: FakeKube, tmp_path: Path) -> None:
    result = dbt_job.build_in_pod("dbt-run-a", _repo(tmp_path), "m", lambda _: None)
    assert result.returncode == 0
    assert [n["name"] for n in result.nodes] == ["m"]
    assert (tmp_path / "bin" / "args").read_text().startswith("build --select m")
    post = [r for r in kube.requests if r[0] == "POST"]
    assert post == [
        (
            "POST",
            "/apis/batch/v1/namespaces/fairtier-transform/jobs",
            "Bearer worker-token",
        )
    ]
    assert kube.runner is not None
    assert kube.runner.wait(timeout=20) == 0


def test_each_run_gets_its_own_value(kube: FakeKube, tmp_path: Path) -> None:
    repo = _repo(tmp_path)
    dbt_job.build_in_pod("dbt-run-a", repo, "", lambda _: None)
    assert kube.runner is not None
    kube.runner.wait(timeout=20)
    dbt_job.build_in_pod("dbt-run-b", repo, "", lambda _: None)

    def nonce(name: str) -> str:
        env = _pod_spec(kube.jobs[name])["containers"][0]["env"]
        return {e["name"]: e.get("value") for e in env}["DBT_RUN_NONCE"]

    assert len(nonce("dbt-run-a")) == 64
    assert nonce("dbt-run-a") != nonce("dbt-run-b")


def test_a_pod_that_is_never_created_fails_with_a_hint(
    kube: FakeKube, tmp_path: Path
) -> None:
    kube.start_runner = False
    with pytest.raises(RuntimeError, match="quota or Pod Security"):
        dbt_job.build_in_pod("dbt-run-a", _repo(tmp_path), "", lambda _: None)


def test_a_failed_network_check_is_the_reason(kube: FakeKube, tmp_path: Path) -> None:
    kube.start_runner = False

    def created(job: dict[str, Any]) -> None:
        kube.pod_status = {
            "phase": "Failed",
            "containerStatuses": [
                {
                    "state": {
                        "terminated": {
                            "exitCode": 1,
                            "reason": "Error",
                            "message": "the network rules are not in force: ...",
                        }
                    }
                }
            ],
        }

    with patch.object(kube, "start", created):
        kube.start_runner = True
        with pytest.raises(RuntimeError, match="the network rules are not in force"):
            dbt_job.build_in_pod("dbt-run-a", _repo(tmp_path), "", lambda _: None)


@pytest.mark.parametrize(
    ("status", "expected"),
    [
        (
            {
                "containerStatuses": [
                    {"state": {"terminated": {"reason": "OOMKilled", "exitCode": 137}}}
                ]
            },
            "dbt ran out of memory: the run pod's limit is 576Mi",
        ),
        (
            {"phase": "Failed", "reason": "Evicted", "message": "ephemeral storage"},
            "the run pod was evicted: ephemeral storage",
        ),
        (
            {"phase": "Failed", "reason": "DeadlineExceeded"},
            "the run pod reached its deadline",
        ),
        (
            {
                "containerStatuses": [
                    {
                        "state": {
                            "waiting": {
                                "reason": "ImagePullBackOff",
                                "message": "no such tag",
                            }
                        }
                    }
                ]
            },
            "the run pod can't start: ImagePullBackOff no such tag",
        ),
        (
            {
                "containerStatuses": [
                    {"state": {"terminated": {"reason": "Error", "exitCode": 2}}}
                ]
            },
            "exit code 2",
        ),
        ({"phase": "Running", "podIP": "10.42.0.9"}, ""),
        (
            {
                "containerStatuses": [
                    {"state": {"terminated": {"reason": "Completed", "exitCode": 0}}}
                ]
            },
            "",
        ),
    ],
)
def test_the_pod_status_is_the_reason(
    kube: FakeKube, status: dict[str, Any], expected: str
) -> None:
    kube.jobs["dbt-run-a"] = {}
    kube.pod_status = status
    reason = dbt_job.failure_reason(kube.kube, "dbt-run-a")
    if expected:
        assert expected in reason
    else:
        assert reason == ""


def test_a_job_that_failed_without_a_pod(kube: FakeKube) -> None:
    kube.jobs["dbt-run-a"] = {
        "status": {
            "conditions": [
                {
                    "type": "Failed",
                    "status": "True",
                    "reason": "DeadlineExceeded",
                    "message": "too long",
                }
            ]
        }
    }
    assert dbt_job.failure_reason(kube.kube, "dbt-run-a") == (
        "the run pod failed: DeadlineExceeded too long"
    )


def test_delete_is_idempotent(kube: FakeKube) -> None:
    kube.jobs["dbt-run-a"] = {}
    dbt_job.delete_job("dbt-run-a", kube.kube)
    dbt_job.delete_job("dbt-run-a", kube.kube)
    assert kube.deleted == ["dbt-run-a", "dbt-run-a"]
    delete = next(r for r in kube.requests if r[0] == "DELETE")
    assert delete[1] == "/apis/batch/v1/namespaces/fairtier-transform/jobs/dbt-run-a"


def test_leftovers_are_deleted(kube: FakeKube) -> None:
    kube.jobs = {"dbt-run-a": {}, "dbt-run-b": {}}
    assert dbt_job.delete_leftovers(kube.kube) == 2
    assert sorted(kube.deleted) == ["dbt-run-a", "dbt-run-b"]
    (listing,) = [r for r in kube.requests if r[0] == "GET"]
    assert "labelSelector=app%3Ddbt-run" in listing[1]


def test_an_api_error_names_the_answer(kube: FakeKube) -> None:
    with pytest.raises(dbt_job.KubeError, match="404"):
        kube.kube.call("GET", "/apis/batch/v1/namespaces/fairtier-transform/jobs/none")


# --- the parent deletes the Job in every ending ---


def _cfg() -> TransformationConfig:
    return TransformationConfig(
        id="t1",
        name="nightly",
        repo_url="",
        repo_ref="main",
        git_credentials={},
        schedule=None,
        trigger_after_pipeline_id="",
        dbt_selector="",
        enabled=True,
    )


def _report(status: str) -> TransformationRunReport:
    now = datetime.now(UTC).isoformat()
    return TransformationRunReport(
        transformation_id="t1", status=status, started_at=now, completed_at=now
    )


@pytest.mark.parametrize("ending", ["success", "failed", "raised"])
def test_the_parent_deletes_the_job(ending: str) -> None:
    seen: list[str] = []

    def supervise(target: Any, cfg: TransformationConfig, **_: Any) -> Any:
        seen.append(cfg.dbt_job_name)
        if ending == "raised":
            raise KeyboardInterrupt
        return _report(ending)

    deleted: list[str] = []
    with (
        patch.object(run_isolation, "_supervise", supervise),
        patch.object(dbt_job, "delete_job", deleted.append),
    ):
        if ending == "raised":
            with pytest.raises(KeyboardInterrupt):
                run_isolation.run_transformation_isolated(_cfg())
        else:
            assert run_isolation.run_transformation_isolated(_cfg()).status == ending
    assert seen[0].startswith("dbt-run-")
    assert deleted == seen


def _hang(conn: Any, cfg: TransformationConfig, trace_context: Any) -> None:
    """A run child whose dbt is still building: it never reports."""
    import time

    os.setsid()
    time.sleep(300)


def test_a_cancel_stops_the_run_and_deletes_its_job(
    kube: FakeKube, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A workflow run's cancel reaches a pod-mode dbt run: the run child is
    stopped and the parent deletes the run's Job — that is what stops dbt
    in its pod — and the run ends cancelled."""
    monkeypatch.setattr(config, "DBT_RUN_MODE", "pod")
    monkeypatch.setattr(config, "TRANSFORMATION_RUN_TIMEOUT_SECONDS", 600)
    monkeypatch.setattr(run_isolation, "_transformation_child_main", _hang)
    names: list[str] = []
    real_name = dbt_job.new_job_name

    def new_job_name() -> str:
        names.append(real_name())
        return names[-1]

    monkeypatch.setattr(dbt_job, "new_job_name", new_job_name)
    cancel = threading.Event()
    threading.Timer(1.0, cancel.set).start()

    report = run_isolation.run_transformation_isolated(_cfg(), cancel=cancel)

    assert report.status == "cancelled"
    assert report.error_message == run_isolation.CANCELLED_MESSAGE
    assert names and kube.deleted == names
    assert (
        "DELETE",
        f"/apis/batch/v1/namespaces/{config.DBT_RUN_NAMESPACE}/jobs/{names[0]}",
    ) in [(method, path) for method, path, _ in kube.requests]


def test_a_failed_delete_does_not_change_the_report() -> None:
    def fail(name: str) -> None:
        raise dbt_job.KubeError(0, "Kubernetes can't be reached")

    with (
        patch.object(run_isolation, "_supervise", lambda *a, **k: _report("success")),
        patch.object(dbt_job, "delete_job", fail),
    ):
        assert run_isolation.run_transformation_isolated(_cfg()).status == "success"


def test_container_mode_makes_no_job(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "DBT_RUN_MODE", "container")
    seen: list[str] = []

    def supervise(target: Any, cfg: TransformationConfig, **_: Any) -> Any:
        seen.append(cfg.dbt_job_name)
        return _report("success")

    with (
        patch.object(run_isolation, "_supervise", supervise),
        patch.object(dbt_job, "delete_job", lambda name: pytest.fail("deleted")),
    ):
        run_isolation.run_transformation_isolated(_cfg())
    assert seen == [""]


# --- configuration ---


@pytest.mark.parametrize(
    "missing",
    [
        "DBT_RUN_IMAGE",
        "DBT_RUN_TOKEN_AUDIENCE",
        "DBT_RUN_LAKEKEEPER_URL",
        "DBT_RUN_MEMORY_LIMIT",
        "DBT_RUN_NETWORK_CHECK",
    ],
)
def test_pod_mode_refuses_to_start_incomplete(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.setattr(config, missing, "")
    with pytest.raises(ValueError, match=missing):
        config._check_run_pod()


def test_pod_mode_needs_a_run_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "TRANSFORMATION_RUN_TIMEOUT_SECONDS", 0)
    with pytest.raises(ValueError, match="TRANSFORMATION_RUN_TIMEOUT_SECONDS"):
        config._check_run_pod()


def test_the_check_may_be_switched_off_explicitly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(config, "DBT_RUN_NETWORK_CHECK", "off")
    config._check_run_pod()
    monkeypatch.setattr(config, "DBT_RUN_NETWORK_CHECK", "postgres")
    with pytest.raises(ValueError):
        config._check_run_pod()


def test_the_worker_clears_leftovers_at_start_and_survives_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dlt_worker import main

    calls: list[str] = []

    def leftovers() -> int:
        calls.append("pod")
        raise dbt_job.KubeError(403, "forbidden")

    with patch.object(dbt_job, "delete_leftovers", leftovers):
        main._delete_leftover_run_jobs()
        monkeypatch.setattr(config, "DBT_RUN_MODE", "container")
        main._delete_leftover_run_jobs()
    assert calls == ["pod"]


def test_the_pod_checks_its_own_node_and_bounds_its_disk() -> None:
    container = _pod_spec(dbt_job.job_manifest("dbt-run-x", "n" * 64))["containers"][0]
    (node,) = [e for e in container["env"] if e["name"] == "DBT_RUN_NODE_IP"]
    assert node["valueFrom"] == {"fieldRef": {"fieldPath": "status.hostIP"}}
    assert container["resources"]["limits"]["ephemeral-storage"] == "7Gi"
    assert container["resources"]["requests"]["ephemeral-storage"] == "64Mi"


def test_a_failed_delete_is_tried_again() -> None:
    calls: list[str] = []

    class Flaky:
        def call(self, method: str, path: str, *args: Any, **kwargs: Any) -> Any:
            calls.append(method)
            if len(calls) < 3:
                raise dbt_job.KubeError(500, "etcd is busy")
            return {}

    with patch.object(dbt_job.time, "sleep", lambda s: None):
        dbt_job.delete_job("dbt-run-a", cast("dbt_job.Kube", Flaky()))
    assert calls == ["DELETE"] * 3


def test_a_delete_that_keeps_failing_says_so() -> None:
    class Down:
        def call(self, *args: Any, **kwargs: Any) -> Any:
            raise dbt_job.KubeError(0, "Kubernetes can't be reached")

    with (
        patch.object(dbt_job.time, "sleep", lambda s: None),
        pytest.raises(dbt_job.KubeError),
    ):
        dbt_job.delete_job("dbt-run-a", cast("dbt_job.Kube", Down()))


def test_leftovers_are_swept_before_every_run() -> None:
    order: list[str] = []

    def supervise(target: Any, cfg: TransformationConfig, **_: Any) -> Any:
        order.append("run")
        return _report("success")

    with (
        patch.object(run_isolation, "_supervise", supervise),
        patch.object(dbt_job, "delete_leftovers", lambda: order.append("sweep") or 0),
        patch.object(dbt_job, "delete_job", lambda name: order.append("delete")),
    ):
        run_isolation.run_transformation_isolated(_cfg())
    assert order == ["sweep", "run", "delete"]


def test_an_unknown_mode_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in {
        "CUSTOMER_SLUG": "s",
        "FAIRTIER_API_URL": "http://api",
        "PIPELINES_DIR": "/p",
        "LAKEKEEPER_URL": "http://lk",
        "AWS_ACCESS_KEY_ID": "a",
        "AWS_SECRET_ACCESS_KEY": "b",
        "AWS_ENDPOINT_URL": "http://s3",
        "AWS_REGION": "r",
        "S3_BUCKET": "b",
        "DBT_RUN_MODE": "Pod",
    }.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match="DBT_RUN_MODE"):
        config.load()
