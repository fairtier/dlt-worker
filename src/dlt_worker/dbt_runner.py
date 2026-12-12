"""Runs dbt in a container of its own, away from what the worker holds.

A dbt project is somebody else's code: its SQL, macros and packages can read
any file and, through /proc, the environment of any process of the same user.
The worker holds the key that decrypts the source credentials, the storage
keys and the workspace database's password. So with ``DBT_RUNNER_ADDR`` set the
worker doesn't start dbt itself. It clones the project and sends it to this
runner, which has no volume in common with the worker, runs as another user,
and gets only what a build needs: the catalog's address and a way in, its own
token (catalog_token.py) or the OAuth client.

One connection is one run. The runner greets it with ``{"ready": true}``, the
worker then sends a JSON line and a tar of the checkout, and the runner answers
with JSON lines: log lines, a beat every few seconds, and the outcome. The
worker trusts none of it: it never unpacks or opens anything that comes back,
and it cuts what it keeps to size.

A connection that waited while a run went on may come from that run, so after
each run every waiting connection gets ``{"busy": true}`` and is closed unread.
The worker connects again; nobody else is left by then.

The server does nothing but accept and start a process per run. That keeps it
at about 15 MB while no run is active, and a finished run leaves nothing
behind. Imports that cost memory therefore belong in ``_serve_run``.

Nothing a run starts may outlive it: a process left running would read the
token of every later run. A run can leave its process group (``setsid``), so in
the container, where the server is PID 1, it kills every other process after
each run and empties the temp dir. Started any other way it can only stop the
run's own process group, and says so.

With ``--once`` it is the runner of a pod made for one run (dbt_job.py). There
it first checks that the pod's NetworkPolicies are in force: it connects to
``DBT_RUN_NETWORK_CHECK`` until that is refused, because for the first moments
of a new pod they may not be yet. Then it listens, and only the connection
that first sends the run's value (``DBT_RUN_NONCE``, from the worker that made
the Job) gets the run. Everything else is closed unread. After that one run it
exits, and the pod with everything the run left goes away.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager, suppress
from typing import TYPE_CHECKING, Any, NoReturn

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from dlt_worker.transformation_runner import BuildResult

# How often the runner shows that it is alive. It is also how it notices that
# the worker is gone, e.g. at the run's deadline, and stops dbt.
_BEAT_SECONDS = 5
_SILENCE_SECONDS = 60
# The runner container may be restarting, e.g. after it ran out of memory.
_CONNECT_SECONDS = 60
_MAX_LINE = 16 * 1024 * 1024

# --once: how long a connection has to send the run's value, how long the
# runner waits for the worker at all, and how long for the network rules.
_NONCE_SECONDS = 10
_ACCEPT_SECONDS = 600
_CHECK_SECONDS = 30
_MAX_NONCE_LINE = 256
_KUBELET_PORT = 10250
# Where Kubernetes takes a container's termination message from: the
# worker reads it as the reason a run pod ended.
_TERMINATION_LOG = "/dev/termination-log"


def _address(addr: str) -> tuple[str, int]:
    host, _, port = addr.rpartition(":")
    return host, int(port)


# --- in the dbt container ---


def _undumpable() -> None:
    """No process of the same user may read this one's memory or /proc files,
    or attach to it. Linux only, and best effort elsewhere."""
    with suppress(OSError, AttributeError):
        import ctypes

        pr_set_dumpable = 4
        ctypes.CDLL(None, use_errno=True).prctl(pr_set_dumpable, 0, 0, 0, 0)


def serve(addr: str) -> None:
    """Accept runs one at a time, until SIGTERM. A run in progress finishes."""
    busy = stopping = False
    _undumpable()
    if os.getpid() != 1:
        print(
            "dbt runner: not PID 1, so a process that a run moves out of its"
            " process group can outlive the run",
            file=sys.stderr,
        )

    def stop(signum: int, frame: object) -> None:
        nonlocal stopping
        stopping = True
        if not busy:
            raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    with socket.create_server(_address(addr)) as server:
        while not stopping:
            conn, _ = server.accept()
            busy = True
            with conn:
                run = _start_run(conn)
            run.wait()
            _end_run(run.pid)
            _turn_away_waiting(server)
            busy = False


def _turn_away_waiting(server: socket.socket) -> None:
    """Close every connection that waited during the run, without reading it."""
    server.setblocking(False)
    try:
        while True:
            try:
                conn, _ = server.accept()
            except (BlockingIOError, InterruptedError):
                return
            with conn, suppress(OSError):
                conn.setblocking(True)
                conn.settimeout(1)
                conn.sendall(b'{"busy": true}\n')
    finally:
        server.setblocking(True)


def _end_run(pid: int) -> None:
    """Stop whatever the run with this pid left behind."""
    if os.getpid() != 1:
        with suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)
        return
    # kill(-1) reaches every process but PID 1. Orphans become PID 1's children,
    # so it reaps them, and repeats until there is nobody left to signal: a
    # process forked while the signal went round would otherwise be missed.
    while True:
        try:
            os.kill(-1, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            break
        while True:
            try:
                os.waitpid(-1, 0)
            except ChildProcessError:
                break
    _empty(tempfile.gettempdir())


def _empty(directory: str) -> None:
    """Remove what is in directory, so a run finds nothing of the one before."""
    import shutil

    with suppress(OSError), os.scandir(directory) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                # A run may have taken its own rights away from a directory.
                # Top down, so each is opened only after it was given back.
                with suppress(OSError):
                    os.chmod(entry.path, 0o700, follow_symlinks=False)
                for root, dirs, _ in os.walk(entry.path):
                    for name in dirs:
                        with suppress(OSError):
                            os.chmod(
                                os.path.join(root, name), 0o700, follow_symlinks=False
                            )
                shutil.rmtree(entry.path, ignore_errors=True)
            else:
                with suppress(OSError):
                    os.unlink(entry.path)


def _start_run(conn: socket.socket) -> subprocess.Popen[bytes]:
    """Greet conn and start the process that serves the run on it."""
    with suppress(OSError):
        conn.sendall(b'{"ready": true}\n')
    return subprocess.Popen(
        [sys.executable, "-m", "dlt_worker.dbt_runner", "run"],
        stdin=conn.fileno(),
        stdout=conn.fileno(),
        start_new_session=True,
    )


# --- in a run pod (--once) ---


def network_targets(value: str) -> list[tuple[str, int]]:
    """Parse ``host:port[,host:port...]``; an IPv6 host goes in brackets."""
    targets = []
    for item in value.split(","):
        host, sep, port = item.strip().rpartition(":")
        host = host.removeprefix("[").removesuffix("]")
        if not sep or not host or not port.isdigit():
            raise ValueError(f"not host:port: {item.strip()!r}")
        targets.append((host, int(port)))
    return targets


def check_network(
    targets: list[tuple[str, int]], seconds: float = _CHECK_SECONDS
) -> str | None:
    """None once a connection to every target has been refused, else why not.

    The targets are services the pod's NetworkPolicies must keep it away from.
    For the first few milliseconds of a pod the rules may not be in place
    yet; once a target is refused it stays refused (measured on k3s, 50
    pods). A target that still answers after ``seconds`` means the rules
    are not enforced at all, e.g. a CNI without NetworkPolicy.
    """
    import time

    deadline = time.monotonic() + seconds
    waiting = list(targets)
    while waiting:
        host, port = waiting[0]
        try:
            addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            return f"the network check can't find {host}:{port} ({exc})"
        blocked = True
        for family, kind, proto, _, address in addresses:
            with socket.socket(family, kind, proto) as probe:
                probe.settimeout(1)
                try:
                    probe.connect(address)
                except OSError:
                    continue
                blocked = False
                break
        if blocked:
            waiting.pop(0)
            continue
        if time.monotonic() > deadline:
            return (
                f"the network rules are not in force: the run pod reaches"
                f" {host}:{port}. The cluster must enforce NetworkPolicy"
                " (dbtRun.requireNetworkPolicy in workspace-gitops)."
            )
        time.sleep(0.05)
    return None


def _terminate(message: str) -> NoReturn:
    """End the pod with message as the reason the worker reports."""
    print(f"dbt runner: {message}", file=sys.stderr)
    with (
        suppress(OSError),
        open(os.environ.get("DBT_RUN_TERMINATION_LOG", _TERMINATION_LOG), "w") as log,
    ):
        log.write(message[:2000])
    sys.exit(1)


def _accept_worker(server: socket.socket, nonce: bytes) -> socket.socket | None:
    """The first connection that sends the run's value, None if none came."""
    import hmac
    import time

    expected = b'{"nonce": "' + nonce + b'"}'
    deadline = time.monotonic() + _ACCEPT_SECONDS
    while (left := deadline - time.monotonic()) > 0:
        server.settimeout(left)
        try:
            conn, _ = server.accept()
        except TimeoutError:
            return None
        line = b""
        # For the whole line, not per read: a peer that trickles bytes
        # mustn't keep the worker waiting.
        until = time.monotonic() + _NONCE_SECONDS
        with suppress(OSError):
            while not line.endswith(b"\n") and len(line) < _MAX_NONCE_LINE:
                conn.settimeout(max(until - time.monotonic(), 0.001))
                chunk = conn.recv(_MAX_NONCE_LINE - len(line))
                if not chunk:
                    break
                line += chunk
        if hmac.compare_digest(line.strip(), expected):
            conn.settimeout(None)
            return conn
        conn.close()
    return None


def serve_once(addr: str) -> None:
    """Check the network, then serve one run for the worker, then return."""
    _undumpable()
    # Out of the environment before anything else starts: a run's processes
    # can't read it from here.
    nonce = os.environ.pop("DBT_RUN_NONCE", "").encode()
    if len(nonce) < 32:
        _terminate("DBT_RUN_NONCE is missing or too short")
    check = os.environ.get("DBT_RUN_NETWORK_CHECK", "")
    if check != "off":
        try:
            targets = network_targets(check)
        except ValueError as exc:
            _terminate(f"DBT_RUN_NETWORK_CHECK must be host:port or 'off': {exc}")
        # And the kubelet on the pod's own node: always up while a pod runs,
        # so a check can't pass because a target happened to be down.
        if node := os.environ.get("DBT_RUN_NODE_IP", ""):
            targets.append((node, _KUBELET_PORT))
        seconds = float(os.environ.get("DBT_RUN_NETWORK_CHECK_SECONDS", _CHECK_SECONDS))
        reason = check_network(targets, seconds)
        if reason:
            _terminate(reason)
    with socket.create_server(_address(addr)) as server:
        conn = _accept_worker(server, nonce)
        if conn is None:
            _terminate(f"no worker came for the run within {_ACCEPT_SECONDS}s")
        # Nobody else gets in while the run goes on.
        server.close()
        with conn:
            run = _start_run(conn)
        run.wait()


def _serve_run() -> None:
    """One run: the request on stdin, the answer on stdout."""
    import json
    import logging
    import tarfile
    import threading

    from dlt_worker import config
    from dlt_worker.transformation_runner import build_project

    lock = threading.Lock()

    def send(**message: Any) -> None:
        with lock:
            sys.stdout.write(json.dumps(message) + "\n")
            sys.stdout.flush()

    class SendLog(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            with suppress(OSError):
                send(log=record.getMessage())

    def stop(signum: int, frame: object) -> None:
        # As an exception, so that dbt is stopped and the checkout removed.
        raise SystemExit(128 + signum)

    def beat(done: threading.Event) -> None:
        while not done.wait(_BEAT_SECONDS):
            try:
                send(beat=True)
            except OSError:
                os.kill(os.getpid(), signal.SIGTERM)
                return

    _undumpable()
    signal.signal(signal.SIGTERM, stop)
    logging.basicConfig(level=logging.INFO, handlers=[SendLog()], force=True)
    done = threading.Event()
    threading.Thread(target=beat, args=(done,), daemon=True).start()
    try:
        config.load_dbt()
        request = json.loads(sys.stdin.buffer.readline(_MAX_LINE))
        with tempfile.TemporaryDirectory(prefix="dbt-run-") as tmpdir:
            with tarfile.open(fileobj=sys.stdin.buffer, mode="r|") as tar:
                tar.extractall(tmpdir, filter="data")
            _drain()
            result = build_project(
                os.path.join(tmpdir, "repo"), tmpdir, request["selector"]
            )
        send(result=result._asdict())
    except (tarfile.LinkOutsideDestinationError, tarfile.AbsoluteLinkError) as exc:
        _drain()
        send(
            error=f"the repository contains a link to a file outside it"
            f" ({exc.tarinfo.name.removeprefix('repo/')}); dbt runs can only use"
            " files in the repository"
        )
    except Exception as exc:
        logging.getLogger(__name__).exception("The dbt run failed")
        _drain()
        send(error=str(exc))
    finally:
        done.set()


def _drain() -> None:
    """Read the rest of the request. Closing a connection with unread data
    resets it, and the worker would lose the answer."""
    while sys.stdin.buffer.read(1 << 20):
        pass


# --- in the worker ---


def build_remotely(
    addr: str,
    clone_dir: str,
    selector: str,
    log: Callable[[str], None],
    *,
    nonce: str = "",
    ended: Callable[[], str] | None = None,
    connect_seconds: float = _CONNECT_SECONDS,
) -> BuildResult:
    """Have the runner at addr build the checkout in clone_dir.

    A runner started with --once takes the run only after nonce. ``ended``
    says why the runner is gone for good (its pod ended), so that waiting
    for it stops early with that reason; empty while it may still come.
    """
    import json
    import tarfile

    from dlt_worker.transformation_runner import BuildResult

    with _connect_ready(addr, nonce, ended, connect_seconds) as (conn, stream):
        try:
            stream.write(json.dumps({"selector": selector}).encode() + b"\n")
            with tarfile.open(fileobj=stream, mode="w|") as tar:
                tar.add(clone_dir, arcname="repo")
            stream.flush()
            conn.shutdown(socket.SHUT_WR)
        except (BrokenPipeError, ConnectionResetError):
            pass  # The runner gave up early and has said why.
        while line := _read_line(stream):
            message = json.loads(line)
            if "log" in message:
                log(str(message["log"])[:_MAX_LOG_CHARS])
            elif "error" in message:
                raise RuntimeError(str(message["error"])[:_MAX_ERROR_CHARS])
            elif "result" in message:
                return _bounded(BuildResult(**message["result"]))
    raise RuntimeError(
        "dbt was stopped before it finished, most likely because it ran out of memory"
    )


# What the worker keeps of the runner's answer, whatever the runner sends.
_MAX_LOG_CHARS = 4000
_MAX_ERROR_CHARS = 2000
_MAX_NAME_CHARS = 500


def _bounded(result: BuildResult) -> BuildResult:
    from dlt_worker.dbt_results import MAX_MESSAGE_CHARS
    from dlt_worker.transformation_runner import (
        _MAX_NODE_RESULTS,
        _OUTPUT_TAIL_CHARS,
    )

    def text(value: Any, limit: int) -> str:
        return str(value)[:limit]

    nodes = [
        {
            "resource_type": text(node.get("resource_type", ""), _MAX_NAME_CHARS),
            "name": text(node.get("name", ""), _MAX_NAME_CHARS),
            "status": text(node.get("status", ""), _MAX_NAME_CHARS),
            "execution_time": float(node.get("execution_time") or 0.0),
            "message": text(node.get("message", ""), MAX_MESSAGE_CHARS),
        }
        for node in list(result.nodes)[:_MAX_NODE_RESULTS]
        if isinstance(node, dict)
    ]
    return result._replace(
        returncode=int(result.returncode),
        tail=text(result.tail, _OUTPUT_TAIL_CHARS),
        nodes=nodes,
        reason=text(result.reason, _MAX_ERROR_CHARS),
    )


@contextmanager
def _connect_ready(
    addr: str,
    nonce: str = "",
    ended: Callable[[], str] | None = None,
    seconds: float = _CONNECT_SECONDS,
) -> Generator[tuple[socket.socket, Any]]:
    """A connection the runner has greeted. A runner that turns it away (busy,
    or restarting) is asked again until ``seconds`` have passed."""
    import json
    import time

    deadline = time.monotonic() + seconds
    while True:
        conn = _connect(addr, ended, deadline)
        stream = conn.makefile("rwb")
        conn.settimeout(_SILENCE_SECONDS)
        try:
            if nonce:
                stream.write(json.dumps({"nonce": nonce}).encode() + b"\n")
                stream.flush()
            greeting = _read_line(stream)
        except (RuntimeError, OSError):
            greeting = b""
        if greeting.strip() == b'{"ready": true}':
            break
        stream.close()
        conn.close()
        if ended and (reason := ended()):
            raise RuntimeError(reason)
        if time.monotonic() > deadline:
            raise RuntimeError("the dbt container doesn't take the run")
        time.sleep(1)
    with conn, stream:
        yield conn, stream


def _read_line(stream: Any) -> bytes:
    try:
        line = stream.readline(_MAX_LINE)
    except ConnectionResetError:
        return b""
    except TimeoutError:
        raise RuntimeError(
            f"the dbt container has not answered for {_SILENCE_SECONDS}s"
        ) from None
    if len(line) == _MAX_LINE:
        raise RuntimeError("the dbt container sent an answer that is too long")
    return line


def _connect(
    addr: str, ended: Callable[[], str] | None = None, deadline: float = 0.0
) -> socket.socket:
    import time

    deadline = deadline or time.monotonic() + _CONNECT_SECONDS
    while True:
        try:
            return socket.create_connection(_address(addr), timeout=_SILENCE_SECONDS)
        except OSError as exc:
            if ended and (reason := ended()):
                raise RuntimeError(reason) from exc
            if time.monotonic() > deadline:
                raise RuntimeError(f"the dbt container is not running: {exc}") from exc
            time.sleep(1)


if __name__ == "__main__":
    if sys.argv[1:] == ["run"]:
        _serve_run()
    elif sys.argv[1:] == ["--once"]:
        serve_once(os.environ.get("DBT_RUNNER_ADDR", "0.0.0.0:8090"))
    else:
        serve(os.environ["DBT_RUNNER_ADDR"])
