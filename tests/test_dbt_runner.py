"""The dbt container: a real server process, with a fake dbt on its PATH."""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from unittest.mock import patch

import pytest

from dlt_worker import config, dbt_runner
from dlt_worker.api_client import TransformationConfig, TransformationRunReport
from dlt_worker.transformation_runner import run_transformation

# $0's directory tells the tests what the run looked like from the inside.
FAKE_DBT = """#!/bin/sh
here=$(dirname "$0")
env | cut -d= -f1 | sort > "$here/env"
echo "$$" > "$here/pid"
echo "$@" >> "$here/args"
echo "building with secret c-sec"
[ -f "$here/hang" ] && sleep 60
[ -f "$here/slow" ] && sleep 2
[ -f "$here/oom" ] && kill -9 "$PPID" && sleep 1
if [ -f "$here/leftover" ]; then
  setsid sh -c 'while :; do date +%s%N > "$1/alive"; sleep 0.1; done' sh "$here" \
    < /dev/null > /dev/null 2>&1 &
fi
msg=""
[ -f "$here/leak" ] && msg="saw c-sec and w-sec"
mkdir -p "repo/target"
cat > "repo/target/run_results.json" <<JSON
{"results": [{"unique_id": "model.p.m", "status": "success", "execution_time": 1,
  "message": "$msg"}]}
JSON
"""


class Runner:
    def __init__(self, root: Path, pid1: bool = False) -> None:
        self.bin = root / "bin"
        self.tmp = root / "tmp"
        self.repo = root / "source"
        for path in (self.bin, self.tmp, self.repo):
            path.mkdir()
        (self.bin / "dbt").write_text(FAKE_DBT)
        (self.bin / "dbt").chmod(0o755)
        (self.repo / "dbt_project.yml").write_text("name: p\n")
        with socket.create_server(("127.0.0.1", 0)) as free:
            self.addr = f"127.0.0.1:{free.getsockname()[1]}"
        # Nothing of the worker's own: no storage keys, no API, no pipelines.
        # As PID 1 of a PID namespace of its own, as in its container.
        prefix = ["unshare", "-Urpf", "--mount-proc", "--kill-child"] if pid1 else []
        self.process = subprocess.Popen(
            [*prefix, sys.executable, "-m", "dlt_worker.dbt_runner"],
            env={
                "PATH": f"{self.bin}:{os.environ['PATH']}",
                "TMPDIR": str(self.tmp),
                "DBT_RUNNER_ADDR": self.addr,
                "LAKEKEEPER_URL": "http://lakekeeper",
                "OIDC_CLIENT_ID": "c-id",
                "OIDC_CLIENT_SECRET": "c-sec",
                "DBT_CATALOG_TOKEN_FILE": os.environ.get("DBT_CATALOG_TOKEN_FILE", ""),
            },
        )

    def seen(self, name: str) -> str:
        path = self.bin / name
        _until(lambda: path.exists() and path.read_text() != "")
        return path.read_text()

    def transform(self, selector: str = "") -> TransformationRunReport:
        def clone(url: str, ref: str, user: str, token: str, dest: str) -> str:
            subprocess.run(["cp", "-a", str(self.repo), dest], check=True)
            return "abc123"

        cfg = TransformationConfig(
            id="t1",
            name="nightly",
            repo_url="https://example.com/dbt.git",
            repo_ref="main",
            git_credentials={},
            schedule=None,
            trigger_after_pipeline_id="",
            dbt_selector=selector,
            enabled=True,
        )
        with patch("dlt_worker.transformation_runner._clone_repo", clone):
            return run_transformation(cfg)


def _until(condition: Callable[[], bool], seconds: float = 20) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def _gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


@pytest.fixture
def runner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Runner]:
    runner = Runner(tmp_path)
    monkeypatch.setattr(config, "DBT_RUNNER_ADDR", runner.addr)
    monkeypatch.setattr(config, "OIDC_CLIENT_SECRET", "c-sec")
    yield runner
    runner.process.kill()
    runner.process.wait()


def test_a_run_is_built_and_reported(
    runner: Runner, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO):
        report = runner.transform("my_model")
    assert report.status == "success", report.error_message
    assert report.models_total == 1
    assert report.commit_sha == "abc123"
    assert json.loads(report.model_results)[0]["name"] == "m"
    assert runner.seen("args").startswith("build --select my_model --project-dir")
    assert "dbt: building with secret ***" in caplog.text
    assert "c-sec" not in caplog.text
    _until(lambda: not list(runner.tmp.iterdir()))


def test_dbt_gets_no_variable_of_the_runner(runner: Runner) -> None:
    runner.transform()
    names = runner.seen("env").split()
    assert "PATH" in names
    assert not {n for n in names if n.startswith(("OIDC", "LAKEKEEPER", "AWS"))}


def test_a_missing_token_is_reported_and_nothing_else_is_tried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DBT_CATALOG_TOKEN_FILE", str(tmp_path / "none"))
    runner = Runner(tmp_path)
    monkeypatch.setattr(config, "DBT_RUNNER_ADDR", runner.addr)
    try:
        report = runner.transform()
    finally:
        runner.process.kill()
        runner.process.wait()
    assert report.status == "failed"
    assert report.error_message.startswith("dbt has no access to the catalog")
    assert not (runner.bin / "args").exists()


def test_a_link_out_of_the_repository_is_refused(runner: Runner) -> None:
    """The worker must not follow it either when it sends the checkout."""
    (runner.repo / "models").mkdir()
    (runner.repo / "models" / "ok.sql").symlink_to("../dbt_project.yml")
    assert runner.transform().status == "success"
    (runner.repo / "models" / "x.sql").symlink_to("../../../elsewhere")
    report = runner.transform()
    assert report.status == "failed"
    assert "a link to a file outside it (models/x.sql)" in report.error_message


def test_a_broken_project_reports_its_error(runner: Runner) -> None:
    (runner.repo / "dbt_project.yml").unlink()
    (runner.repo / "big").write_bytes(b"x" * 5_000_000)
    report = runner.transform()
    assert report.error_message == "dbt_project.yml not found at the repository root"


def test_model_results_carry_no_secret(
    runner: Runner, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The runner cleans what it holds, the worker what only the worker holds."""
    monkeypatch.setattr(config, "AWS_SECRET_ACCESS_KEY", "w-sec")
    (runner.bin / "leak").touch()
    report = runner.transform()
    assert report.status == "success", report.error_message
    assert "saw *** and ***" in report.model_results
    assert "c-sec" not in report.model_results
    assert "w-sec" not in report.model_results


def _pid_namespaces() -> bool:
    try:
        return (
            subprocess.run(
                ["unshare", "-Urpf", "--mount-proc", "--kill-child", "true"],
                capture_output=True,
                timeout=10,
                check=False,
            ).returncode
            == 0
        )
    except (OSError, subprocess.TimeoutExpired):
        return False


@pytest.mark.skipif(
    not _pid_namespaces(), reason="this machine allows no PID namespace"
)
def test_nothing_a_run_starts_outlives_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Not even a process that left the run's process group with setsid."""
    runner = Runner(tmp_path, pid1=True)
    monkeypatch.setattr(config, "DBT_RUNNER_ADDR", runner.addr)
    try:
        (runner.bin / "leftover").touch()
        report = runner.transform()
        assert report.status == "success", report.error_message
        alive = runner.seen("alive")
        time.sleep(1)
        assert (runner.bin / "alive").read_text() == alive, "a process is still running"
        assert not list(runner.tmp.iterdir())
        # and the runner itself carries on.
        assert runner.transform().status == "success"
    finally:
        runner.process.kill()
        runner.process.wait()


def test_a_request_left_waiting_during_a_run_is_turned_away(runner: Runner) -> None:
    """A run could queue a request of its own, to be run with the next token."""
    (runner.bin / "slow").touch()
    reports: list[TransformationRunReport] = []
    first = threading.Thread(target=lambda: reports.append(runner.transform()))
    first.start()
    runner.seen("pid")
    with socket.create_connection(dbt_runner._address(runner.addr)) as queued:
        queued.sendall(b'{"selector": "queued"}\n')
        subprocess.run(
            ["tar", "c", "--transform", "s/^source/repo/", "source"],
            cwd=runner.repo.parent,
            stdout=queued.fileno(),
            check=True,
        )
        queued.shutdown(socket.SHUT_WR)
        first.join()
        assert reports[0].status == "success", reports[0].error_message
        assert queued.makefile("rb").readline() == b'{"busy": true}\n'
    (runner.bin / "slow").unlink()
    assert runner.transform("next").status == "success"
    assert "queued" not in runner.seen("args")


def test_the_runner_is_not_dumpable(runner: Runner) -> None:
    """Another process of its user can't read its memory or attach to it."""
    dbt_runner._connect(runner.addr).close()
    status = Path(f"/proc/{runner.process.pid}/status")
    if not status.exists():
        pytest.skip("no /proc")
    # A non-dumpable process's /proc files belong to root.
    assert Path(f"/proc/{runner.process.pid}/environ").stat().st_uid == 0


def test_the_temp_dir_is_emptied_even_of_a_locked_directory(tmp_path: Path) -> None:
    locked = tmp_path / "a" / "b"
    locked.mkdir(parents=True)
    (locked / "f").write_text("x")
    locked.chmod(0)
    (tmp_path / "a").chmod(0)
    dbt_runner._empty(str(tmp_path))
    assert not list(tmp_path.iterdir())


def test_a_run_that_dies_is_reported_and_the_next_one_works(runner: Runner) -> None:
    (runner.bin / "oom").touch()
    report = runner.transform()
    assert report.status == "failed"
    assert "ran out of memory" in report.error_message
    (runner.bin / "oom").unlink()
    assert runner.transform().status == "success"


def test_dbt_stops_when_the_worker_is_gone(runner: Runner) -> None:
    """The run's deadline kills the worker's process and closes the connection."""
    (runner.bin / "hang").touch()
    with dbt_runner._connect(runner.addr) as conn:
        conn.sendall(b'{"selector": ""}\n')
        subprocess.run(
            ["tar", "c", "--transform", "s/^source/repo/", "source"],
            cwd=runner.repo.parent,
            stdout=conn.fileno(),
            check=True,
        )
        conn.shutdown(socket.SHUT_WR)
        pid = int(runner.seen("pid"))
    _until(lambda: _gone(pid))
    _until(lambda: not list(runner.tmp.iterdir()))


def test_sigterm_lets_the_run_finish(runner: Runner) -> None:
    (runner.bin / "slow").touch()
    reports: list[TransformationRunReport] = []
    run = threading.Thread(target=lambda: reports.append(runner.transform()))
    run.start()
    runner.seen("pid")
    runner.process.send_signal(signal.SIGTERM)
    run.join()
    assert reports[0].status == "success", reports[0].error_message
    assert runner.process.wait(10) == 0


def test_an_idle_runner_stops_at_once(runner: Runner) -> None:
    dbt_runner._connect(runner.addr).close()
    time.sleep(1)
    runner.process.send_signal(signal.SIGTERM)
    assert runner.process.wait(10) == 0


def test_a_missing_container_is_named(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(dbt_runner, "_CONNECT_SECONDS", 0)
    with pytest.raises(RuntimeError, match="the dbt container is not running"):
        dbt_runner._connect("127.0.0.1:1")


def test_the_server_imports_nothing_that_costs_memory() -> None:
    """It stays up for good next to the worker on a 4 GB machine."""
    code = "import sys, dlt_worker.dbt_runner; print(*sys.modules)"
    loaded = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    ).stdout.split()
    assert not {"dlt", "requests", "yaml", "opentelemetry", "json"} & set(loaded)
