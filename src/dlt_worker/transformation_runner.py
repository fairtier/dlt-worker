"""Clones dbt projects and runs them from TransformationConfig objects.

The execution half of FairTier's git-backed dbt transformation layer:
shallow-clones the configured git repo, generates ``profiles.yml`` at run
time (credentials never live in git), and runs ``dbt build`` — the
dbt-oss binary, as a subprocess with an allowlisted environment — against
the box's DuckDB, with the Lakekeeper Iceberg catalog defined in the
clone's catalogs.yml. Data-file access uses credentials vended by the
Lakekeeper REST catalog, so no S3 secret is needed.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
from collections import deque
from datetime import UTC, datetime
from typing import Any, NamedTuple
from urllib.parse import quote

import yaml

from dlt_worker import catalog_token, config, dbt_job, dbt_runner, telemetry
from dlt_worker.api_client import TransformationConfig, TransformationRunReport
from dlt_worker.catalog_token import CatalogToken
from dlt_worker.dbt_project import SECRET_NAME, prepare_project
from dlt_worker.dbt_results import count_nodes, read_run_results

logger = logging.getLogger(__name__)

# Fallback dbt profile name when dbt_project.yml doesn't declare one.
_DEFAULT_PROFILE_NAME = "fairtier"

# Seconds before a git operation is aborted.
_GIT_TIMEOUT = 300

# Bound on the serialized per-node results (keep the report payload small).
_MAX_NODE_RESULTS = 200


def _step_span(name: str) -> Any:
    """A child span for one step of a run, with exception recording OFF.

    Everything raised in here can quote the git token (git echoes the clone
    URL, dbt echoes profile contents) and a span's recorded exception is
    past the reach of ``_sanitize``. The sanitized message reaches the trace
    exactly once, as the outer run span's status, set by the caller.
    """
    return telemetry.tracer.start_as_current_span(
        name, record_exception=False, set_status_on_exception=False
    )


def run_transformation(cfg: TransformationConfig) -> TransformationRunReport:
    """Clone and run a dbt project from the given config. Returns a run report."""
    started_at = datetime.now(UTC)
    token = ""
    commit_sha = ""
    tmpdir = tempfile.mkdtemp(prefix="dbt-run-")

    try:
        repo_url, username, token = _resolve_repo(cfg)
        clone_dir = os.path.join(tmpdir, "repo")
        with _step_span("dlt_worker.git.clone") as span:
            commit_sha = _clone_repo(
                repo_url, cfg.repo_ref or "main", username, token, clone_dir
            )
            # The ref is config, the sha is what actually ran — both belong
            # on the trace; the URL never does (it can carry a userinfo).
            span.set_attribute("dlt_worker.git.ref", cfg.repo_ref or "main")
            span.set_attribute("dlt_worker.git.commit_sha", commit_sha)

        secrets = _run_secrets(token)
        # Its own span because a transformation's time is essentially all
        # here, and "clone was slow" vs "the build was slow" is the first
        # question asked of a long run.
        with _step_span("dlt_worker.dbt.build"):
            if config.DBT_RUN_MODE == "pod":
                if not cfg.dbt_job_name:
                    raise RuntimeError("the run has no Job name")
                res = dbt_job.build_in_pod(
                    cfg.dbt_job_name,
                    clone_dir,
                    cfg.dbt_selector,
                    lambda line: logger.info("%s", _sanitize(line, *secrets)),
                )
            elif config.DBT_RUNNER_ADDR:
                res = dbt_runner.build_remotely(
                    config.DBT_RUNNER_ADDR,
                    clone_dir,
                    cfg.dbt_selector,
                    lambda line: logger.info("%s", _sanitize(line, *secrets)),
                )
            else:
                res = build_project(clone_dir, tmpdir, cfg.dbt_selector, secrets)

        # From the dbt container they arrive cleaned of what it holds. What only
        # the worker holds is taken out here.
        nodes = [_sanitize_node(node, secrets) for node in res.nodes]
        models_total, models_failed, tests_total, tests_failed = count_nodes(nodes)

        success = res.returncode == 0
        error_message = ""
        if success:
            logger.info(
                "Transformation %s completed: %d models, %d tests (commit %s)",
                cfg.name,
                models_total,
                tests_total,
                commit_sha,
            )
        else:
            if models_failed or tests_failed:
                error_message = (
                    f"dbt build failed: {models_failed} models "
                    f"and {tests_failed} tests failed"
                )
            else:
                tail = _sanitize(res.tail, *secrets)
                error_message = f"dbt build failed (exit {res.returncode}): {tail}"
            if res.reason:
                error_message = f"{res.reason} {error_message}"
            logger.error("Transformation %s failed: %s", cfg.name, error_message)

        return TransformationRunReport(
            transformation_id=cfg.id,
            status="success" if success else "failed",
            started_at=started_at.isoformat(),
            completed_at=datetime.now(UTC).isoformat(),
            commit_sha=commit_sha,
            models_total=models_total,
            models_failed=models_failed,
            tests_total=tests_total,
            tests_failed=tests_failed,
            model_results=json.dumps(nodes[:_MAX_NODE_RESULTS]),
            error_message=error_message,
            run_id=cfg.pending_run_id,
        )

    except Exception as exc:
        # _sanitize is a second line of defense: git errors are already
        # sanitized at the source, but nothing token-shaped may ever
        # reach the run report.
        logger.exception("Transformation %s failed", cfg.name)
        return TransformationRunReport(
            transformation_id=cfg.id,
            status="failed",
            started_at=started_at.isoformat(),
            completed_at=datetime.now(UTC).isoformat(),
            commit_sha=commit_sha,
            error_message=_sanitize(str(exc), *_run_secrets(token)),
            run_id=cfg.pending_run_id,
        )

    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


class BuildResult(NamedTuple):
    returncode: int
    # The end of dbt's output, already sanitized.
    tail: str
    # Per-node results, as read_run_results returns them.
    nodes: list[dict[str, Any]]
    # Why it failed, where dbt's own output doesn't make that clear.
    reason: str = ""


def build_project(
    clone_dir: str, tmpdir: str, selector: str, secrets: tuple[str, ...] | None = None
) -> BuildResult:
    """Prepare the checkout and run ``dbt deps`` and ``dbt build`` on it.

    Runs in the dbt container when there is one (see dbt_runner), so it must
    need nothing but what ``config.load_dbt`` loads.
    """
    if secrets is None:
        secrets = _run_secrets("")
    token = None
    if config.DBT_CATALOG_TOKEN_FILE:
        token = catalog_token.read(config.DBT_CATALOG_TOKEN_FILE)
        secrets = (*secrets, token.value)
        catalog_token.check_access(
            token, config.LAKEKEEPER_URL, config.LAKEKEEPER_WAREHOUSE
        )
        if token.expires_at:
            logger.info("This run has access to the catalog until %s", token.end())
    prepare_project(clone_dir)
    profiles_dir = _write_profiles(clone_dir, tmpdir, token)
    env = _dbt_env(_dbt_home(tmpdir))

    # dbt (and DuckDB's iceberg extension) resolve relative paths against
    # the process cwd, which in the container is a non-writable /app —
    # the extension's staging mkdir fails there. Run from the temp dir.
    _run_deps(clone_dir, profiles_dir, tmpdir, env, secrets)

    build_args = ["build"]
    if selector:
        build_args += ["--select", selector]
    res = _run_dbt(build_args, clone_dir, profiles_dir, tmpdir, env, secrets)
    nodes = read_run_results(clone_dir, lambda text: _sanitize(text, *secrets))
    reason = ""
    if res.returncode:
        output = "\n".join([res.tail, *(n["message"] for n in nodes)])
        if token:
            reason = catalog_token.outlived(token, output)
            reason = reason or catalog_token.forbidden(output)
        reason = reason or _catalog_trouble(output)
    return BuildResult(res.returncode, res.tail, nodes, reason)


# What DuckDB says when a server can't be reached, followed by the request's URL.
_SERVER_AWAY = re.compile(
    r"(?:Request returned HTTP 50[234]|Could not connect to server"
    r"|Server returned nothing|Failure when receiving data)[^\n]*?"
    r"HTTP [A-Z]+ to '([^']*)"
)


def _catalog_trouble(output: str) -> str:
    """Why a failed run failed, if the catalog was away for a moment.

    The model isn't run again here. DuckDB itself repeats a request for about
    half a second. If a commit still fails, it may have been saved with only its
    answer lost, and a model that appends would add its rows twice.
    """
    if any(
        url.startswith(f"{config.LAKEKEEPER_URL}/")
        for url in _SERVER_AWAY.findall(output)
    ):
        what = (
            "The catalog could not be reached, for example because it was restarting."
        )
    elif "CatalogCommitConflicts" in output:
        what = (
            "The table changed while a model was being saved: something else wrote"
            " to it, or the catalog saved the model and its answer was lost."
        )
    else:
        return ""
    return (
        f"{what} Run the transformation again. If the failed model appends rows"
        " without a unique_key, check first whether they are already there."
    )


def _check_repo_url(name: str, url: str) -> None:
    """A connected repo must be an https:// URL, or the hosted repo's own.

    git takes local paths, file://, ssh and its other transports too; a
    local one would clone the worker's own disk (its pipelines checkout, any
    repo it can reach) into a run. The hosted repo is exempt because the
    box sets it: there it is the in-cluster Gitea over plain http.
    """
    if url == config.TRANSFORM_REPO_URL:
        return
    scheme, sep, rest = url.partition("://")
    if not sep or scheme.lower() != "https" or not rest or rest.startswith("/"):
        raise ValueError(f"Transformation {name!r}: repo_url must be an https:// URL")


def _resolve_repo(cfg: TransformationConfig) -> tuple[str, str, str]:
    """Resolve the clone URL and git credentials for a transformation.

    A connected repo (repo_url set) uses its own credentials; an empty
    repo_url means the hosted repo — fall back to TRANSFORM_REPO_URL and
    the TRANSFORM_GIT_* env credentials. Returns (url, username, token).
    """
    if cfg.repo_url:
        _check_repo_url(cfg.name, cfg.repo_url)
        creds = cfg.git_credentials
        return cfg.repo_url, creds.get("username", ""), creds.get("token", "")

    if config.TRANSFORM_REPO_URL:
        return (
            config.TRANSFORM_REPO_URL,
            config.TRANSFORM_GIT_USERNAME,
            config.TRANSFORM_GIT_TOKEN,
        )

    raise ValueError(
        f"Transformation {cfg.name!r}: no repo_url configured and "
        "TRANSFORM_REPO_URL is not set"
    )


def _git_auth_env(username: str, token: str) -> dict[str, str]:
    """Git credentials as GIT_CONFIG_* env vars (http.extraheader Basic auth).

    Credentials embedded in the clone URL would be readable in
    /proc/<pid>/cmdline by anything sharing the PID namespace while the
    clone runs, and git persists that URL in the checkout's .git/config
    for the run's duration. A header delivered through the environment is
    visible to neither.
    """
    if not username and not token:
        return {}
    basic = base64.b64encode(f"{username}:{token}".encode()).decode("ascii")
    return {
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "http.extraheader",
        "GIT_CONFIG_VALUE_0": f"Authorization: Basic {basic}",
    }


def _sanitize(text: str, *secrets: str) -> str:
    """Replace each secret in text with *** so it never leaks into logs or
    run reports (git echoes the clone URL in its errors, dbt can quote its
    profile). Empty secrets are skipped: replacing "" would mangle all."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***").replace(quote(secret, safe=""), "***")
    return text


def _sanitize_node(node: dict[str, Any], secrets: tuple[str, ...]) -> dict[str, Any]:
    """A node's result with each secret in its texts replaced by ***."""
    return {
        key: _sanitize(value, *secrets) if isinstance(value, str) else value
        for key, value in node.items()
    }


def _run_secrets(token: str) -> tuple[str, ...]:
    """Every secret a run's dbt output can quote: the git token, and the
    catalog and storage credentials the worker holds."""
    return (token, config.OIDC_CLIENT_SECRET, config.AWS_SECRET_ACCESS_KEY)


def _clone_repo(url: str, ref: str, username: str, token: str, dest: str) -> str:
    """Shallow-clone ref of url into dest. Returns the commit SHA.

    Credentials travel via the environment (see _git_auth_env), never
    argv; stderr is still sanitized before it can reach a run report as a
    second line of defense.
    """
    env = {**os.environ, **_git_auth_env(username, token)}
    try:
        result = subprocess.run(
            # "--" so a url beginning with "-" is never read as an option.
            ["git", "clone", "--depth", "1", "--branch", ref, "--", url, dest],
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT,
            env=env,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise RuntimeError(f"git clone timed out after {_GIT_TIMEOUT}s") from None
    if result.returncode != 0:
        raise RuntimeError(
            f"git clone failed: {_sanitize(result.stderr.strip(), token)}"
        )

    result = subprocess.run(
        ["git", "-C", dest, "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        timeout=_GIT_TIMEOUT,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"git rev-parse failed: {_sanitize(result.stderr.strip(), token)}"
        )
    return result.stdout.strip()


def _read_profile_name(project_dir: str) -> str:
    """Read the profile name from dbt_project.yml, with a fallback default."""
    path = os.path.join(project_dir, "dbt_project.yml")
    try:
        with open(path) as f:
            project = yaml.safe_load(f) or {}
    except FileNotFoundError:
        return _DEFAULT_PROFILE_NAME
    return project.get("profile") or _DEFAULT_PROFILE_NAME


def _duckdb_settings(tmpdir: str) -> dict[str, Any]:
    """DuckDB SET statements applied when dbt opens its database.

    Only settings that are global in DuckDB belong here: dbt runs these on
    a connection it then closes, so a session-scoped setting would be lost
    before the first model (see dbt_project.py for the one that is). Each
    bound is skippable by configuring it empty, which restores DuckDB's own
    default — the rollback if a bound turns out too tight.
    """
    settings: dict[str, Any] = {}
    if config.DBT_DUCKDB_MEMORY_LIMIT:
        settings["memory_limit"] = config.DBT_DUCKDB_MEMORY_LIMIT
    if config.DBT_DUCKDB_THREADS:
        settings["threads"] = int(config.DBT_DUCKDB_THREADS)
    # Spill inside the run's temp dir by default: it is removed with the
    # run, so a killed build can't leave its spill behind on the box.
    settings["temp_directory"] = config.DBT_DUCKDB_TEMP_DIR or os.path.join(
        tmpdir, "duckdb-temp"
    )
    if config.DBT_DUCKDB_MAX_TEMP_SIZE:
        settings["max_temp_directory_size"] = config.DBT_DUCKDB_MAX_TEMP_SIZE
    # The remote-file cache keeps what a build read resident after the read
    # (110-120 MiB measured on a 192MB limit): memory the writer then lacks.
    settings["enable_external_file_cache"] = False
    # The extensions are baked; a missing one must fail, not be downloaded.
    settings["autoinstall_known_extensions"] = False
    # Native code anybody may publish. Off before anything of the project
    # runs; DuckDB refuses to turn it on again (dbt_project.py checks it).
    settings["allow_community_extensions"] = False
    return settings


def _catalog_secret(token: CatalogToken | None) -> dict[str, str]:
    """What DuckDB authenticates to the catalog with: one or the other."""
    secret = {"type": "iceberg", "name": SECRET_NAME}
    if token:
        return {**secret, "token": token.value}
    return {
        **secret,
        "client_id": config.OIDC_CLIENT_ID,
        "client_secret": config.OIDC_CLIENT_SECRET,
        "oauth2_server_uri": config.OIDC_TOKEN_URL,
    }


def _write_profiles(
    project_dir: str, tmpdir: str, token: CatalogToken | None = None
) -> str:
    """Generate profiles.yml in the temp dir and return its directory.

    Always generated at run time — never taken from the repo — so catalog
    credentials stay out of git. The profile targets the box's DuckDB and
    carries dbt's catalog token or the OAuth2 client; the catalog itself is
    attached from catalogs.yml (dbt_project.py). Data-file access uses credentials
    vended by the catalog, so no S3 secret is written.

    The profile is also where DuckDB is told how much memory it may use.
    Left alone it sizes its buffer manager from *host* RAM, which on a
    single-node box is everyone else's RAM as well; bounded, it spills to
    the run's temp dir instead. Generating the profile ourselves is what
    makes that a guarantee rather than a request of the customer's repo.
    """
    profile_name = _read_profile_name(project_dir)
    profiles = {
        profile_name: {
            "target": "box",
            "outputs": {
                "box": {
                    "type": "duckdb",
                    "path": os.path.join(tmpdir, "dbt.duckdb"),
                    "threads": 2,
                    "extensions": ["iceberg", "httpfs"],
                    "settings": _duckdb_settings(tmpdir),
                    "secrets": [_catalog_secret(token)],
                },
            },
        },
    }

    profiles_dir = os.path.join(tmpdir, "profiles")
    os.makedirs(profiles_dir, exist_ok=True)
    with open(os.path.join(profiles_dir, "profiles.yml"), "w") as f:
        yaml.safe_dump(profiles, f, sort_keys=False)
    return profiles_dir


# The only variables the dbt subprocess inherits. A customer model can read
# any environment variable through env_var(), and the worker's own holds
# the box's catalog, database and git credentials.
_DBT_ENV_PASSTHROUGH = (
    "PATH",
    "LANG",
    "LC_ALL",
    "TZ",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
)


def _dbt_env(home: str) -> dict[str, str]:
    """The environment of the dbt subprocess: an allowlist, never a copy."""
    env = {k: os.environ[k] for k in _DBT_ENV_PASSTHROUGH if k in os.environ}
    env["HOME"] = home
    # dbt-oss v2 sends usage data by default and does not honour DO_NOT_TRACK.
    env["DBT_ENGINE_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DO_NOT_TRACK"] = "1"
    return env


def _dbt_home(tmpdir: str) -> str:
    """A writable per-run HOME whose .duckdb links to the baked extensions.

    DuckDB loads extensions from $HOME/.duckdb/extensions before any profile
    setting applies, so the directory has to be there by HOME; the link
    keeps the baked set read-only while dbt writes what it needs to HOME.
    """
    home = os.path.join(tmpdir, "home")
    os.makedirs(home, exist_ok=True)
    baked = os.path.join(config.DBT_DUCKDB_HOME, ".duckdb")
    if os.path.isdir(baked):
        os.symlink(baked, os.path.join(home, ".duckdb"))
    return home


# The dbt-oss binary, resolved from PATH (baked at /usr/local/bin).
_DBT = "dbt"

# How much of dbt's own output a failed run's report carries when dbt
# failed before any node ran (and so wrote no run_results.json).
_OUTPUT_TAIL_CHARS = 2000


class _DbtResult(NamedTuple):
    returncode: int
    # The last _OUTPUT_TAIL_CHARS of dbt's output, already sanitized.
    tail: str


# Longest piece of one output line read at a time, so a single huge line
# can't grow the worker's memory without bound.
_READ_CHUNK_CHARS = 8192


def _run_dbt(
    args: list[str],
    project_dir: str,
    profiles_dir: str,
    cwd: str,
    env: dict[str, str],
    secrets: tuple[str, ...],
) -> _DbtResult:
    """Run one dbt command to completion, streaming its output to the log.

    Each line is sanitized and logged as it arrives, so a run's progress
    reaches the container logs even if the run is later killed; only a
    bounded tail is kept for the report. No timeout here: the run's
    wall-clock deadline is enforced by the parent (run_isolation), which
    kills this whole process group.
    """
    proc = subprocess.Popen(
        [
            _DBT,
            *args,
            "--project-dir",
            project_dir,
            "--profiles-dir",
            profiles_dir,
            "--target",
            "box",
        ],
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    tail: deque[str] = deque()
    tail_chars = 0
    try:
        stdout = proc.stdout
        assert stdout is not None  # stdout=PIPE always sets it
        for line in iter(lambda: stdout.readline(_READ_CHUNK_CHARS), ""):
            line = _sanitize(line, *secrets)
            logger.info("dbt: %s", line.rstrip())
            tail.append(line)
            tail_chars += len(line)
            while tail_chars - len(tail[0]) >= _OUTPUT_TAIL_CHARS:
                tail_chars -= len(tail.popleft())
        returncode = proc.wait()
    finally:
        # Reached with dbt still running only when this process is being
        # stopped (SIGTERM → SystemExit) or reading failed. Stop dbt within
        # the parent's SIGKILL grace so the caller's cleanup can run.
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if proc.stdout is not None:
            proc.stdout.close()
    return _DbtResult(returncode, "".join(tail)[-_OUTPUT_TAIL_CHARS:])


def _run_deps(
    project_dir: str,
    profiles_dir: str,
    cwd: str,
    env: dict[str, str],
    secrets: tuple[str, ...],
) -> None:
    """Run ``dbt deps`` when the project declares packages."""
    has_packages = any(
        os.path.exists(os.path.join(project_dir, name))
        for name in ("packages.yml", "package-lock.yml")
    )
    if not has_packages:
        return

    with _step_span("dlt_worker.dbt.deps"):
        res = _run_dbt(["deps"], project_dir, profiles_dir, cwd, env, secrets)
    if res.returncode != 0:
        raise RuntimeError(f"dbt deps failed: {res.tail}")
