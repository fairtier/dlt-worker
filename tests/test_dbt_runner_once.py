"""The one-shot runner of a run pod: network check, then one run for whoever
knows the run's value."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from dlt_worker import dbt_runner
from dlt_worker.transformation_runner import BuildResult

FAKE_DBT = """#!/bin/sh
here=$(dirname "$0")
echo "$@" >> "$here/args"
mkdir -p "repo/target"
cat > "repo/target/run_results.json" <<JSON
{"results": [{"unique_id": "model.p.m", "status": "success", "execution_time": 1,
  "message": ""}]}
JSON
"""

NONCE = "a" * 64


def _free_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as free:
        return free.getsockname()[1]


class _Answering:
    """A TCP server that accepts until stopped: a target the rules don't block."""

    def __init__(self) -> None:
        self.server = socket.create_server(("127.0.0.1", 0))
        self.server.settimeout(0.1)
        self.port = self.server.getsockname()[1]
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        while not self.stopped.is_set():
            try:
                conn, _ = self.server.accept()
            except TimeoutError:
                continue
            conn.close()
        self.server.close()

    def stop(self) -> None:
        self.stopped.set()
        self.thread.join()


@pytest.fixture
def answering() -> Iterator[_Answering]:
    server = _Answering()
    yield server
    server.stop()


# --- the network check ---


def test_the_check_fails_while_a_target_answers(answering: _Answering) -> None:
    reason = dbt_runner.check_network([("127.0.0.1", answering.port)], seconds=1)
    assert reason is not None
    assert "the network rules are not in force" in reason
    assert f"127.0.0.1:{answering.port}" in reason


def test_the_check_passes_when_every_target_is_refused() -> None:
    started = time.monotonic()
    assert dbt_runner.check_network([("127.0.0.1", _free_port())], seconds=5) is None
    assert time.monotonic() - started < 2


def test_the_check_waits_for_the_rules_to_arrive(answering: _Answering) -> None:
    threading.Timer(0.5, answering.stop).start()
    reason = dbt_runner.check_network([("127.0.0.1", answering.port)], seconds=10)
    assert reason is None


def test_every_target_has_to_be_blocked(answering: _Answering) -> None:
    targets = [("127.0.0.1", _free_port()), ("127.0.0.1", answering.port)]
    assert dbt_runner.check_network(targets, seconds=1) is not None


def test_a_target_that_does_not_resolve_fails_the_check() -> None:
    reason = dbt_runner.check_network([("no-such-host.invalid", 5432)], seconds=1)
    assert reason is not None
    assert "no-such-host.invalid" in reason


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("postgresql.fairtier-system:5432", [("postgresql.fairtier-system", 5432)]),
        ("a:1, b:2", [("a", 1), ("b", 2)]),
        ("[fd00::1]:5432", [("fd00::1", 5432)]),
    ],
)
def test_check_targets_are_parsed(value: str, expected: list[tuple[str, int]]) -> None:
    assert dbt_runner.network_targets(value) == expected


@pytest.mark.parametrize("value", ["", "nohost", "a:b", ":5"])
def test_a_missing_or_broken_check_target_is_refused(value: str) -> None:
    with pytest.raises(ValueError):
        dbt_runner.network_targets(value)


# --- the one-shot server ---


class OnceRunner:
    def __init__(self, root: Path, env: dict[str, str]) -> None:
        self.bin = root / "bin"
        self.tmp = root / "tmp"
        self.repo = root / "source"
        for path in (self.bin, self.tmp, self.repo):
            path.mkdir()
        (self.bin / "dbt").write_text(FAKE_DBT)
        (self.bin / "dbt").chmod(0o755)
        (self.repo / "dbt_project.yml").write_text("name: p\n")
        self.termination_log = root / "termination-log"
        self.port = _free_port()
        self.addr = f"127.0.0.1:{self.port}"
        self.process = subprocess.Popen(
            [sys.executable, "-m", "dlt_worker.dbt_runner", "--once"],
            env={
                "PATH": f"{self.bin}:{os.environ['PATH']}",
                "TMPDIR": str(self.tmp),
                "DBT_RUNNER_ADDR": self.addr,
                "LAKEKEEPER_URL": "http://lakekeeper",
                "DBT_RUN_TERMINATION_LOG": str(self.termination_log),
                **env,
            },
            stderr=subprocess.PIPE,
        )

    def build(self, nonce: str) -> BuildResult:
        return dbt_runner.build_remotely(
            self.addr, str(self.repo), "", lambda line: None, nonce=nonce
        )

    def close(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait()
        if self.process.stderr:
            self.process.stderr.close()


@pytest.fixture
def once(tmp_path: Path) -> Iterator[OnceRunner]:
    runner = OnceRunner(
        tmp_path, {"DBT_RUN_NONCE": NONCE, "DBT_RUN_NETWORK_CHECK": "off"}
    )
    yield runner
    runner.close()


def _connect(addr: str, seconds: float = 20) -> socket.socket:
    host, _, port = addr.rpartition(":")
    deadline = time.monotonic() + seconds
    while True:
        try:
            return socket.create_connection((host, int(port)), timeout=5)
        except OSError:
            assert time.monotonic() < deadline, "the runner never listened"
            time.sleep(0.05)


def test_one_run_for_the_right_value_then_the_runner_exits(once: OnceRunner) -> None:
    result = once.build(NONCE)
    assert result.returncode == 0
    assert [n["name"] for n in result.nodes] == ["m"]
    assert once.process.wait(timeout=20) == 0


def test_a_wrong_value_gets_no_greeting_and_no_run(once: OnceRunner) -> None:
    with _connect(once.addr) as conn:
        conn.sendall(json.dumps({"nonce": "b" * 64}).encode() + b"\n")
        assert conn.recv(100) == b""
    with _connect(once.addr) as conn:
        conn.sendall(b"{}\n")
        assert conn.recv(100) == b""
    assert not (once.bin / "args").exists()
    # Still waiting for the worker, who then gets the run.
    assert once.process.poll() is None
    assert once.build(NONCE).returncode == 0


def test_a_connection_that_sends_nothing_does_not_block_the_worker(
    once: OnceRunner,
) -> None:
    silent = _connect(once.addr)
    try:
        started = time.monotonic()
        assert once.build(NONCE).returncode == 0
        assert time.monotonic() - started < dbt_runner._NONCE_SECONDS + 10
    finally:
        silent.close()


def test_the_value_never_reaches_dbt(once: OnceRunner) -> None:
    (once.bin / "dbt").write_text(FAKE_DBT + 'env > "$here/env"\n')
    once.build(NONCE)
    assert NONCE not in (once.bin / "env").read_text()


def test_without_a_value_nothing_listens(tmp_path: Path) -> None:
    runner = OnceRunner(tmp_path, {"DBT_RUN_NETWORK_CHECK": "off"})
    try:
        assert runner.process.wait(timeout=20) != 0
        assert "DBT_RUN_NONCE" in runner.termination_log.read_text()
    finally:
        runner.close()


def test_without_a_check_setting_nothing_listens(tmp_path: Path) -> None:
    runner = OnceRunner(tmp_path, {"DBT_RUN_NONCE": NONCE})
    try:
        assert runner.process.wait(timeout=20) != 0
        assert "DBT_RUN_NETWORK_CHECK" in runner.termination_log.read_text()
    finally:
        runner.close()


def test_open_network_stops_the_run_before_it_listens(
    tmp_path: Path, answering: _Answering
) -> None:
    runner = OnceRunner(
        tmp_path,
        {
            "DBT_RUN_NONCE": NONCE,
            "DBT_RUN_NETWORK_CHECK": f"127.0.0.1:{answering.port}",
            "DBT_RUN_NETWORK_CHECK_SECONDS": "1",
        },
    )
    try:
        assert runner.process.wait(timeout=20) == 1
        assert "the network rules are not in force" in (
            runner.termination_log.read_text()
        )
        with pytest.raises(OSError):
            socket.create_connection(("127.0.0.1", runner.port), timeout=1).close()
    finally:
        runner.close()


def test_a_trickling_connection_is_cut_off(once: OnceRunner) -> None:
    """The value has _NONCE_SECONDS in all, not per byte."""
    slow = _connect(once.addr)
    stop = threading.Event()

    def trickle() -> None:
        while not stop.wait(1):
            try:
                slow.sendall(b"{")
            except OSError:
                return

    threading.Thread(target=trickle, daemon=True).start()
    try:
        started = time.monotonic()
        assert once.build(NONCE).returncode == 0
        assert time.monotonic() - started < dbt_runner._NONCE_SECONDS + 10
    finally:
        stop.set()
        slow.close()
