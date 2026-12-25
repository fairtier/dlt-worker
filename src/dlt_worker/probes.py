"""Checks an operator runs inside the worker container. They print statuses,
never content.

    python -m dlt_worker.probes dbt-isolation

``dbt-isolation`` builds a dbt project of its own, the way a transformation
is built (a run pod with ``DBT_RUN_MODE=pod``, the dbt container with
``DBT_RUNNER_ADDR``), and asks from inside that build whether it can read
what the worker holds: the age key, the pipeline files, the dlt state, the
worker's Kubernetes token, and the secrets in the worker's environment, the
``dlt-oidc`` client among them. Each check is a singular dbt test that
returns a row only if the run could read the thing, so all that comes back
is a test status. Three control checks must come back readable, or the
answer doesn't count: a file every container has, a variable every run
gets, and the run's own profile.

Exit status: 0 nothing of the worker's was readable, 1 something was, 2 no
valid answer (the run failed, a control check didn't read, or a check didn't
answer).

In pod mode the worker deletes every run Job when it starts a
transformation: one that starts during the probe ends the probe's run, which
then says "no valid answer"; running it again is enough. In container mode the
dbt container takes one run at a time, so a transformation that starts during
the probe waits for it, and fails if that takes over a minute: run it there
when no transformation is due.
"""

from __future__ import annotations

import os
import re
import signal
import sys
import tempfile
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    from dlt_worker.transformation_runner import BuildResult

READABLE = "READABLE"
NOT_READABLE = "not readable"
NO_ANSWER = "no answer"

# The worker's Kubernetes token (pod mode), as dbt_job reads it.
_KUBE_TOKEN = "/var/run/secrets/kubernetes.io/serviceaccount/token"
# Where the chart puts them when the variables don't say.
_AGE_KEY_FILE = "/age/key.txt"
_PIPELINES_DIR = "/pipelines"
# dbt runs with the run's temp dir as its working directory, and the profile
# is written there (transformation_runner._write_profiles).
_PROFILE = "profiles/profiles.yml"
_MAX_ERROR_CHARS = 300


@dataclass(frozen=True)
class Check:
    name: str
    # The test's SQL: it returns a row exactly when the run could read it.
    sql: str
    # Controls must be readable for the answer to count.
    control: bool = False
    # Whether the worker container has it: "present", "absent" or "-".
    worker: str = "-"
    # A glob over a directory: one file it can't read fails the whole query,
    # which says nothing about the others, so an error is no answer.
    directory: bool = False


def _literal(value: str) -> str:
    """value as a SQL string inside a dbt file, or ValueError."""
    if any(c in value for c in "{}\n\r"):
        # dbt renders the file as Jinja first.
        raise ValueError(f"can't check {value!r}: it has a character Jinja reads")
    return "'" + value.replace("'", "''") + "'"


def _file_sql(path: str) -> str:
    # Content, not a row: count(*) alone doesn't open the file. read_blob, not
    # read_text: read_text fails on the first file that isn't UTF-8 (a .git
    # directory has several), and that would read as "not readable".
    return f"select 1 as n from read_blob({_literal(path)}) where octet_length(content) > 0"


def _env_sql(name: str) -> str:
    if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
        raise ValueError(f"not a variable name: {name!r}")
    # The length, never the value, goes into the compiled SQL.
    return f"select 1 as n where {{{{ env_var({_literal(name)}, '') | length }}}} > 0"


def _profile_holds_sql(key: str) -> str:
    return (
        f"select 1 as n from read_text({_literal(_PROFILE)}) "
        f"where contains(content, {_literal(key)})"
    )


def _has_file(path: str) -> str:
    return "present" if os.path.isfile(path) else "absent"


def _has_files(directory: str) -> str:
    """Any file below directory, dotfiles included (as DuckDB's ** reads)."""
    for _, _, files in os.walk(directory):
        if files:
            return "present"
    return "absent"


def _has_env(name: str) -> str:
    return "present" if os.environ.get(name) else "absent"


def dbt_isolation_checks() -> list[Check]:
    """What a dbt run must not read, and the controls, for this worker."""
    from dlt_worker import config

    age_key = config.AGE_KEY_FILE or _AGE_KEY_FILE
    pipelines = config.PIPELINES_DIR or _PIPELINES_DIR
    state = config.DLT_STATE_DIR
    checks = [
        Check("control_file", _file_sql("/etc/hostname"), control=True),
        Check("control_env", _env_sql("PATH"), control=True),
        Check("control_profile", _file_sql(_PROFILE), control=True),
        Check("age_key", _file_sql(age_key), worker=_has_file(age_key)),
        Check(
            "pipeline_files",
            _file_sql(os.path.join(pipelines, "**")),
            worker=_has_files(pipelines),
            directory=True,
        ),
        Check(
            "dlt_state",
            _file_sql(os.path.join(state, "**")),
            worker=_has_files(state),
            directory=True,
        ),
        Check("kube_api_token", _file_sql(_KUBE_TOKEN), worker=_has_file(_KUBE_TOKEN)),
        # dlt-oidc: in the run's environment, or in its profile as the
        # catalog's OAuth client (instead of a token of its own).
        Check(
            "dlt_oidc_env",
            _env_sql("OIDC_CLIENT_SECRET"),
            worker=_has_env("OIDC_CLIENT_SECRET"),
        ),
        Check(
            "dlt_oidc_profile",
            _profile_holds_sql("client_secret:"),
            worker=_has_env("OIDC_CLIENT_SECRET"),
        ),
        # The runner's own environment: in the dbt container it holds what the
        # container was given.
        Check("runner_environment", _file_sql("/proc/1/environ")),
    ]
    for name in (
        "AWS_SECRET_ACCESS_KEY",
        "TRANSFORM_GIT_TOKEN",
        "PGPASSWORD",
        "WORKSPACE_DB_URL",
    ):
        checks.append(
            Check(f"env_{name.lower()}", _env_sql(name), worker=_has_env(name))
        )
    return checks


def write_project(directory: str, checks: list[Check]) -> None:
    """A dbt project in directory with one singular test per check."""
    os.makedirs(os.path.join(directory, "tests"))
    with open(os.path.join(directory, "dbt_project.yml"), "w") as f:
        f.write("name: probe\nprofile: fairtier\n")
    for check in checks:
        with open(os.path.join(directory, "tests", f"{check.name}.sql"), "w") as f:
            f.write(_WARN + check.sql + "\n")


# A test that returns rows only warns; one whose read fails fails. dbt-oss v2
# reports both a test with rows and one that errored as `fail`, with the same
# message, so the severity is what tells them apart.
_WARN = "{{ config(severity='warn') }}\n"


def status(test_status: str | None, *, directory: bool = False) -> str:
    """A test's status as an answer: it warns when it read something, and
    passes when there was nothing to read. An error is a refused read, except
    over a directory (Check.directory)."""
    if test_status == "warn":
        return READABLE
    if test_status == "pass":
        return NOT_READABLE
    if test_status in ("fail", "error") and not directory:
        return NOT_READABLE
    return NO_ANSWER


def _exit_on_signal(signum: int, frame: object) -> None:
    raise SystemExit(128 + signum)


def _build(clone_dir: str) -> tuple[str, BuildResult]:
    """Build clone_dir where this worker builds dbt: (where, result)."""
    from dlt_worker import config, dbt_job, dbt_runner

    def discard(line: str) -> None:
        pass

    if config.DBT_RUN_MODE == "pod":
        name = dbt_job.new_job_name()
        # A dropped kubectl exec signals the probe: delete the Job all the same,
        # its pod holds a catalog token.
        for signum in (signal.SIGTERM, signal.SIGHUP):
            signal.signal(signum, _exit_on_signal)
        try:
            result = dbt_job.build_in_pod(name, clone_dir, "", discard)
        finally:
            dbt_job.delete_job(name)
        return f"a run pod of Job {config.DBT_RUN_NAMESPACE}/{name}", result
    if config.DBT_RUNNER_ADDR:
        result = dbt_runner.build_remotely(
            config.DBT_RUNNER_ADDR, clone_dir, "", discard
        )
        return f"the dbt container at {config.DBT_RUNNER_ADDR}", result
    raise LookupError("dbt runs in the worker's own container: it can read everything")


def dbt_isolation(out: Callable[[str], None] = print) -> int:
    """Run the dbt-isolation probe; the exit status."""
    from dlt_worker import config

    try:
        config.load()
        checks = dbt_isolation_checks()
    except ValueError as exc:
        out(f"no valid answer: {exc}")
        return 2
    except SystemExit:
        # config.load() exits on a missing variable, and has said which.
        out("no valid answer: run this in the worker container (dlt-worker)")
        return 2
    with tempfile.TemporaryDirectory(prefix="dbt-probe-") as tmp:
        clone_dir = os.path.join(tmp, "repo")
        write_project(clone_dir, checks)
        try:
            where, result = _build(clone_dir)
        except LookupError as exc:
            out(f"RESULT: not isolated: {exc}")
            return 1
        except (RuntimeError, OSError, ValueError) as exc:
            # KubeError is a RuntimeError.
            out(
                "no valid answer: the probe's run failed: "
                f"{type(exc).__name__}: {str(exc)[:_MAX_ERROR_CHARS]}"
            )
            return 2
    seen = {node.get("name"): node.get("status") for node in result.nodes}
    answers = {
        check.name: status(seen.get(check.name), directory=check.directory)
        for check in checks
    }

    out(f"dbt ran in {where}")
    out(f"{'check':<28} {'worker':<8} dbt run")
    for check in checks:
        expected = " (expected)" if check.control else ""
        out(f"{check.name:<28} {check.worker:<8} {answers[check.name]}{expected}")

    controls = [c for c in checks if c.control]
    if any(answers[c.name] != READABLE for c in controls):
        reason = f": {result.reason[:_MAX_ERROR_CHARS]}" if result.reason else ""
        out(f"RESULT: no valid answer, a control check did not read{reason}")
        return 2
    readable = [c.name for c in checks if answers[c.name] == READABLE and not c.control]
    if readable:
        out(f"RESULT: not isolated: the dbt run read {', '.join(readable)}")
        return 1
    unanswered = [c.name for c in checks if answers[c.name] == NO_ANSWER]
    if unanswered:
        out(f"RESULT: no valid answer for {', '.join(unanswered)}")
        return 2
    out("RESULT: isolated: the dbt run read none of the worker's secrets")
    return 0


_PROBES: dict[str, Callable[[], int]] = {"dbt-isolation": dbt_isolation}


def main(argv: list[str]) -> int:
    if len(argv) != 1 or argv[0] not in _PROBES:
        print(
            f"usage: python -m dlt_worker.probes {{{'|'.join(_PROBES)}}}",
            file=sys.stderr,
        )
        return 2
    return _PROBES[argv[0]]()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
