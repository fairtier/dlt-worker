"""Configuration loaded from environment variables.

Maps standard AWS env vars and dlt-worker-specific env vars into the
dlt filesystem destination + Iceberg catalog config so that dlt picks
up the storage and catalog settings automatically.
"""

import json
import os
import sys


def _require(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        print(
            f"FATAL: required environment variable {name} is not set", file=sys.stderr
        )
        sys.exit(1)
    return value


def _int(name: str, default: int) -> int:
    """Integer env var with the same clean FATAL a missing _require gives —
    a typo'd value must not crash with a raw traceback."""
    raw = os.environ.get(name, "")
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        print(
            f"FATAL: environment variable {name} must be an integer, got {raw!r}",
            file=sys.stderr,
        )
        sys.exit(1)


# ---------------------------------------------------------------------------
# Worker config
# ---------------------------------------------------------------------------
CUSTOMER_SLUG: str = ""
FAIRTIER_API_URL: str = ""
LAKEKEEPER_URL: str = ""
POLL_INTERVAL_SECONDS: int = 60
DLT_STATE_DIR: str = "/dlt-state"
HEALTHZ_PORT: int = 8080
PIPELINE_MAX_RETRIES: int = 2
PIPELINE_RETRY_BASE_DELAY: int = 30
SNAPSHOT_URL: str = ""
# Pipeline definitions and schedules are read from
# <PIPELINES_DIR>/pipelines/*.yaml (a checkout kept in sync by a sidecar);
# the API poll carries only triggers, the last-run watermark and the
# credentials that have no file. Required as of 0.9.0 — the legacy
# poll-is-truth mode it used to be a lever over was retired with the
# definition fields it read (pipelines-as-files Phase 2.5).
PIPELINES_DIR: str = ""
# Age credentials (files mode): path to the box age identity file (the
# dlt-age Secret mount). When set, pipelines/<name>.credentials.age files
# in the checkout are decrypted and take precedence over polled
# credentials. Unset = credentials come from the poll only (0.1.0
# behavior). This is the Phase-3 rollback lever.
AGE_KEY_FILE: str = ""
# Rows per chunked Iceberg append (see iceberg_stream.py). Bounds the
# worker's peak memory during the load stage; 0 disables the streamed
# patch and restores dlt's materialize-everything behavior.
ICEBERG_LOAD_CHUNK_ROWS: int = 200_000
# Commit the streamed Iceberg load every N appends (see iceberg_stream.py).
# PyIceberg holds every appended data file's metadata in the open transaction
# until commit; across hundreds of chunks that alone can OOM a small worker,
# so we flush to a real snapshot periodically. 0 = single atomic commit at the
# end (pre-0.2.5 behavior). Snapshot expiry in the maintenance CronJob reaps
# the extra snapshots.
ICEBERG_LOAD_COMMIT_EVERY: int = 20
# Re-open the Iceberg table mid-load once its storage credentials are this
# old, in seconds (see iceberg_stream.py). With credential vending the
# catalog mints temporary S3 credentials and PyIceberg never refreshes them,
# so a load that outlives them fails on a metadata write and dlt retries the
# whole package — for `replace`, forever. The response advertises no expiry,
# so this is a conservative interval rather than a derived one. Only takes
# effect at an interim commit, so it needs ICEBERG_LOAD_COMMIT_EVERY > 0.
# 0 disables (pre-0.6.1 behavior).
ICEBERG_CREDENTIAL_REFRESH_SECONDS: int = 900
# Run each pipeline in a short-lived spawned subprocess (see
# run_isolation.py). A big dlt run leaves ~1 GB resident (Arrow buffers,
# dlt caches, allocator free lists) that Python never returns to the OS —
# process exit does. Also contains OOM kills to the run: the kernel kills
# the child, the worker reports a failed run and lives on. 0/false = run
# in-process (pre-0.3.0 behavior). This is the rollback lever.
PIPELINE_SUBPROCESS: bool = True
# Wall-clock limit for one pipeline run attempt, in seconds. A run child
# stuck in an un-timeouted network read would otherwise wedge the poll
# loop forever (no schedules, no triggers) while /healthz stays green.
# On expiry the child is terminated (then killed) and a failed run is
# reported. Only enforced in subprocess mode — an in-process run
# (PIPELINE_SUBPROCESS=0) cannot be safely interrupted. 0 disables.
PIPELINE_RUN_TIMEOUT_SECONDS: int = 21_600
# Wall-clock limit for one dbt transformation run, in seconds. Same purpose
# as PIPELINE_RUN_TIMEOUT_SECONDS and a separate knob because a dbt build is
# a different workload: a model that queries a warehouse table has no
# timeout of its own. 0 disables.
TRANSFORMATION_RUN_TIMEOUT_SECONDS: int = 7_200
# How often, in seconds, to ask the FairTier API for queued source tests
# ("Test connection" in the Console). Much shorter than POLL_INTERVAL_SECONDS
# because a person is watching a spinner: the probe has to run here — this is
# where the drivers, the baked DuckDB extensions and the box's network path
# are — so the only way to make the button feel like a button is to look more
# often. The request is a small POST that usually returns an empty list.
# 0 disables source tests entirely (the rollback lever).
SOURCE_TEST_POLL_SECONDS: int = 10
# How often, in seconds, a workflow run asks the FairTier API whether it has
# been cancelled while one of its steps runs (or waits to retry): the run's
# current report is sent again, and its answer says so (README "Cancel").
# Between steps every report already asks. 0 = no mid-step checks: a cancel
# then takes effect once the step in flight has ended.
WORKFLOW_CANCEL_POLL_SECONDS: int = 15
# Wall-clock limit for one probe. Short on purpose and far below a run's: a
# test that has not answered in a minute has answered — the source is not
# reachable from this box. Only enforced in subprocess mode.
SOURCE_TEST_TIMEOUT_SECONDS: int = 60
# Run each probe in a short-lived spawned subprocess, for the same reasons a
# run is (see run_isolation.py) plus one of its own: a probe opens exactly the
# connections a wrong config makes hang, and a hung connect in the poll loop
# would stop every schedule on the box. 0/false = in-process. Rollback lever.
SOURCE_TEST_SUBPROCESS: bool = True
# DuckDB memory ceiling for a dbt run (a `memory_limit` SET in the generated
# profile). Past it DuckDB spills to DBT_DUCKDB_TEMP_DIR instead of growing,
# which is the difference between a slow model and a box in reclaim thrash —
# the subprocess gives the memory back afterwards, this bounds what it takes
# in the first place. Empty = leave DuckDB's default (80% of RAM, which on a
# box means 80% of everyone else's RAM too).
DBT_DUCKDB_MEMORY_LIMIT: str = "512MB"
# Where DuckDB spills once past that ceiling. Empty = the run's temp dir
# (an emptyDir on the box), which is where a spill belongs: it dies with
# the run.
DBT_DUCKDB_TEMP_DIR: str = ""
# Cap on that spill, so a runaway model fills neither RAM nor the box's
# disk — disk is the box's other silently-exhausted resource. Empty = leave
# DuckDB's default (90% of the filesystem).
DBT_DUCKDB_MAX_TEMP_SIZE: str = "4GB"
# DuckDB's own thread count for a dbt run, as a SET in the generated
# profile. Left alone DuckDB takes the host's core count, and every thread
# holds its own scan and Parquet-writer state (~9-18 MiB each), which on a
# many-core host is enough to run a 192MB build out of memory on its own.
# Not the profile's `threads:` key: that is dbt's model concurrency and
# never reaches DuckDB. Empty = DuckDB's default.
DBT_DUCKDB_THREADS: str = "2"
# httpfs sizes its S3 multipart part buffer as this / 10000 parts, and pins
# one buffer per file being written. DuckDB's default (800GB) makes that
# 76.5 MiB per Iceberg data file — files that are 8 MiB. 1GB clamps the
# part to its 5 MiB minimum. Applied with SET GLOBAL from an on-run-start
# hook (dbt_project.py): a profile SET of an extension setting is
# session-scoped and dbt discards the connection it ran on. Empty = default.
DBT_S3_UPLOADER_MAX_FILESIZE: str = "1GB"
# The `stage_create_tables` option of the lake catalog: a CTAS in place
# instead of dbt's default empty CREATE followed by INSERT.
DBT_STAGE_CREATE_TABLES: bool = False
# Rows per Parquet row group in the Iceberg tables dbt creates, as the table
# property write.parquet.row-group-size (dbt_project.py). DuckDB 2.0 otherwise
# holds a 128 MB row group per thread and per concurrent model in memory, which
# the run's DuckDB memory limit can't hold. 122880 is DuckDB's own row group,
# what DuckDB 1.5 wrote. Empty: dbt's own macro, DuckDB 2.0's 128 MB.
DBT_ICEBERG_ROW_GROUP_SIZE: str = "122880"
# Directory whose .duckdb/extensions holds the extensions baked for the
# dbt binary's DuckDB (see the Dockerfile's dbt stage). A run's HOME links
# to it, because that is where DuckDB looks when the profile LOADs them.
DBT_DUCKDB_HOME: str = "/opt/dbt-duckdb"

# A file with dbt's own token for the catalog (catalog_token.py). When set, dbt
# uses only that, never the OIDC_* client.
DBT_CATALOG_TOKEN_FILE: str = ""

# host:port of the container that runs dbt (dbt_runner.py). Empty runs dbt in
# the worker's own container, where a project can read what the worker can.
DBT_RUNNER_ADDR: str = ""

# "pod": each dbt run gets a Job of its own in DBT_RUN_NAMESPACE (dbt_job.py),
# with its own NetworkPolicies, token and memory limit. Anything else leaves
# it to DBT_RUNNER_ADDR. The rest of DBT_RUN_* describes that pod.
DBT_RUN_MODE: str = ""
DBT_RUN_NAMESPACE: str = "fairtier-transform"
DBT_RUN_IMAGE: str = ""
DBT_RUN_SERVICE_ACCOUNT: str = "dbt-run"
# The run pod's catalog token is issued for this audience only.
DBT_RUN_TOKEN_AUDIENCE: str = ""
# The catalog as seen from the run pod's namespace.
DBT_RUN_LAKEKEEPER_URL: str = ""
DBT_RUN_MEMORY_REQUEST: str = "32Mi"
DBT_RUN_MEMORY_LIMIT: str = ""
DBT_RUN_CPU_REQUEST: str = "10m"
DBT_RUN_CPU_LIMIT: str = "1"
DBT_RUN_TMP_SIZE: str = "6Gi"
# The pod's ephemeral storage: /tmp plus logs and the writable layer.
DBT_RUN_STORAGE_REQUEST: str = "64Mi"
DBT_RUN_STORAGE_LIMIT: str = "7Gi"
# host:port[,host:port] the run pod must NOT reach (dbt_runner.check_network),
# or "off" where the cluster enforces no NetworkPolicy and that is accepted.
DBT_RUN_NETWORK_CHECK: str = ""
# How long a run pod may take to start before the run fails.
DBT_RUN_START_SECONDS: int = 300
# The same three bounds for the `duckdb` source type's extraction engine
# (see duckdb_source.py). Separate knobs from the dbt trio because an
# extraction is a different workload: it streams batches out and should
# rarely need memory at all, so a tight ceiling is safe. Empty memory/temp
# caps restore DuckDB's defaults; an empty temp dir means a per-pipeline
# directory under the system temp dir, wiped on the next run.
PIPELINE_DUCKDB_MEMORY_LIMIT: str = "512MB"
PIPELINE_DUCKDB_TEMP_DIR: str = ""
PIPELINE_DUCKDB_MAX_TEMP_SIZE: str = "4GB"
# Where the `duckdb` source type finds its extension binaries. The image
# bakes SUPPORTED_DUCKDB_EXTENSIONS (duckdb_source.py) into this directory
# at build time, keyed to the duckdb wheel's version/platform, so LOAD
# needs no run-time egress. Empty = DuckDB's default (~/.duckdb). Nothing
# is installed at run time: an extension missing here fails the run.
DUCKDB_EXTENSION_DIR: str = ""
# Local-first run recording: Postgres DSN of the box-local `workspace`
# database (see workspace_db.py). When set, every run is recorded there
# first and the FairTier API report becomes best-effort. Unset = feature
# off (central-only reporting, pre-0.4.0 behavior). This is the rollback
# lever.
WORKSPACE_DB_URL: str = ""
# libpq connection parameters the worker's environment gave through PG*
# variables (the chart sets PGPASSWORD), taken out of os.environ by load().
# workspace_db applies them where WORKSPACE_DB_URL leaves a parameter out,
# which is what libpq did with the variables themselves.
WORKSPACE_DB_PG_PARAMS: dict[str, str] = {}
# Rows per parquet row group for dlt's intermediate extract/normalize files.
# Bounds the worker's peak memory *before* the load stage: normalize rewrites
# one row group at a time, so an uncapped row group (dlt lets pyarrow default
# to ~1M rows) is read whole into RAM — enough to OOM a small worker before the
# (already-bounded) load stage runs. Capping it makes normalize's per-read a
# function of this value, not the dataset size. Matches the filesystem reader's
# chunksize so the whole Arrow pipeline flows in uniform chunks. 0 disables the
# bound and restores dlt defaults. See iceberg_stream.py for the matching
# load-stage bound.
DATA_WRITER_CHUNK_ROWS: int = 100_000

# AWS / S3
AWS_ACCESS_KEY_ID: str = ""
AWS_SECRET_ACCESS_KEY: str = ""
AWS_ENDPOINT_URL: str = ""
AWS_REGION: str = ""
S3_BUCKET: str = ""

# OIDC (for Lakekeeper REST catalog auth)
OIDC_CLIENT_ID: str = ""
OIDC_CLIENT_SECRET: str = ""
OIDC_TOKEN_URL: str = ""

# Lakekeeper warehouse name
LAKEKEEPER_WAREHOUSE: str = "default"

# Transformations (dbt) — optional, only used when transformations are
# configured. The hosted-repo fallback for transformations without a
# connected git repo of their own.
TRANSFORM_REPO_URL: str = ""
TRANSFORM_GIT_USERNAME: str = ""
TRANSFORM_GIT_TOKEN: str = ""


def load_dbt() -> None:
    """Read what a dbt build needs: all that the dbt container is given."""
    global LAKEKEEPER_URL, LAKEKEEPER_WAREHOUSE
    global OIDC_CLIENT_ID, OIDC_CLIENT_SECRET, OIDC_TOKEN_URL
    global DBT_DUCKDB_MEMORY_LIMIT, DBT_DUCKDB_TEMP_DIR, DBT_DUCKDB_MAX_TEMP_SIZE
    global DBT_DUCKDB_THREADS, DBT_S3_UPLOADER_MAX_FILESIZE, DBT_STAGE_CREATE_TABLES
    global DBT_ICEBERG_ROW_GROUP_SIZE
    global DBT_DUCKDB_HOME, DBT_CATALOG_TOKEN_FILE

    LAKEKEEPER_URL = _require("LAKEKEEPER_URL")
    # OIDC (optional — only needed when Lakekeeper OIDC is enabled)
    OIDC_CLIENT_ID = os.environ.get("OIDC_CLIENT_ID", "")
    OIDC_CLIENT_SECRET = os.environ.get("OIDC_CLIENT_SECRET", "")
    OIDC_TOKEN_URL = os.environ.get("OIDC_TOKEN_URL", "")
    LAKEKEEPER_WAREHOUSE = os.environ.get("LAKEKEEPER_WAREHOUSE", "default")
    DBT_DUCKDB_MEMORY_LIMIT = os.environ.get("DBT_DUCKDB_MEMORY_LIMIT", "512MB")
    DBT_DUCKDB_TEMP_DIR = os.environ.get("DBT_DUCKDB_TEMP_DIR", "")
    DBT_DUCKDB_MAX_TEMP_SIZE = os.environ.get("DBT_DUCKDB_MAX_TEMP_SIZE", "4GB")
    DBT_DUCKDB_THREADS = os.environ.get("DBT_DUCKDB_THREADS", "2")
    DBT_S3_UPLOADER_MAX_FILESIZE = os.environ.get("DBT_S3_UPLOADER_MAX_FILESIZE", "1GB")
    DBT_STAGE_CREATE_TABLES = os.environ.get(
        "DBT_STAGE_CREATE_TABLES", "0"
    ).lower() in ("1", "true", "yes")
    DBT_ICEBERG_ROW_GROUP_SIZE = os.environ.get("DBT_ICEBERG_ROW_GROUP_SIZE", "122880")
    DBT_DUCKDB_HOME = os.environ.get("DBT_DUCKDB_HOME", "/opt/dbt-duckdb")
    DBT_CATALOG_TOKEN_FILE = os.environ.get("DBT_CATALOG_TOKEN_FILE", "")


def _check_run_pod() -> None:
    """Refuse to start with a run pod that would be missing a piece."""
    from dlt_worker.dbt_runner import network_targets

    for name in (
        "DBT_RUN_IMAGE",
        "DBT_RUN_TOKEN_AUDIENCE",
        "DBT_RUN_LAKEKEEPER_URL",
        "DBT_RUN_MEMORY_LIMIT",
        "DBT_RUN_NETWORK_CHECK",
    ):
        if not globals()[name]:
            raise ValueError(f"DBT_RUN_MODE=pod needs {name}")
    if DBT_RUN_NETWORK_CHECK != "off":
        network_targets(DBT_RUN_NETWORK_CHECK)
    if TRANSFORMATION_RUN_TIMEOUT_SECONDS <= 0:
        raise ValueError(
            "DBT_RUN_MODE=pod needs TRANSFORMATION_RUN_TIMEOUT_SECONDS > 0:"
            " the run's catalog token has to end"
        )


# libpq reads these when a connection string leaves the parameter out:
# environment variable → connection parameter.
_LIBPQ_ENV = {
    "PGHOST": "host",
    "PGHOSTADDR": "hostaddr",
    "PGPORT": "port",
    "PGDATABASE": "dbname",
    "PGUSER": "user",
    "PGPASSWORD": "password",
    "PGPASSFILE": "passfile",
    "PGSERVICE": "service",
    "PGSERVICEFILE": "servicefile",
    "PGOPTIONS": "options",
    "PGAPPNAME": "application_name",
    "PGSSLMODE": "sslmode",
    "PGSSLCERT": "sslcert",
    "PGSSLKEY": "sslkey",
    "PGSSLROOTCERT": "sslrootcert",
    "PGSSLCRL": "sslcrl",
    "PGCONNECT_TIMEOUT": "connect_timeout",
    "PGTARGETSESSIONATTRS": "target_session_attrs",
}


def take_pg_env() -> dict[str, str]:
    """Remove every PG* variable from os.environ; return what libpq would use.

    libpq fills a parameter a connection string leaves out from these
    variables, in every process that inherits them. A user's sql_database
    pipeline or source test whose connection string names a host but no
    password would then send the worker's own database password, to the
    worker's database or to any host that asks for it in cleartext. So the
    worker keeps them in its config for its own connection (workspace_db)
    and no run child, probe or subprocess ever sees them.
    """
    params: dict[str, str] = {}
    dropped: list[str] = []
    for name in [n for n in os.environ if n.startswith("PG")]:
        value = os.environ.pop(name)
        if param := _LIBPQ_ENV.get(name):
            params[param] = value
        else:
            dropped.append(name)
    if dropped:
        # Names only: the values may be credentials.
        print(
            f"WARNING: removed {', '.join(sorted(dropped))} from the environment;"
            " the worker's database connection does not use them",
            file=sys.stderr,
        )
    return params


def load() -> None:
    """Read env vars and set module-level config. Also injects dlt env vars."""
    global WORKSPACE_DB_PG_PARAMS
    # First, before anything can start a child: a spawned run child calls
    # load() again and finds them already gone, which keeps what it took.
    if taken := take_pg_env():
        WORKSPACE_DB_PG_PARAMS = taken

    load_dbt()

    global CUSTOMER_SLUG, FAIRTIER_API_URL
    global POLL_INTERVAL_SECONDS, DLT_STATE_DIR, HEALTHZ_PORT
    global PIPELINE_MAX_RETRIES, PIPELINE_RETRY_BASE_DELAY, SNAPSHOT_URL
    global PIPELINES_DIR, AGE_KEY_FILE, ICEBERG_LOAD_CHUNK_ROWS
    global ICEBERG_LOAD_COMMIT_EVERY
    global ICEBERG_CREDENTIAL_REFRESH_SECONDS
    global PIPELINE_SUBPROCESS
    global PIPELINE_RUN_TIMEOUT_SECONDS
    global TRANSFORMATION_RUN_TIMEOUT_SECONDS
    global SOURCE_TEST_POLL_SECONDS, SOURCE_TEST_TIMEOUT_SECONDS
    global SOURCE_TEST_SUBPROCESS, WORKFLOW_CANCEL_POLL_SECONDS
    global DBT_RUNNER_ADDR, DBT_RUN_MODE, DBT_RUN_NAMESPACE, DBT_RUN_IMAGE
    global DBT_RUN_SERVICE_ACCOUNT, DBT_RUN_TOKEN_AUDIENCE, DBT_RUN_LAKEKEEPER_URL
    global DBT_RUN_MEMORY_REQUEST, DBT_RUN_MEMORY_LIMIT, DBT_RUN_CPU_REQUEST
    global DBT_RUN_CPU_LIMIT, DBT_RUN_TMP_SIZE, DBT_RUN_NETWORK_CHECK
    global DBT_RUN_START_SECONDS, DBT_RUN_STORAGE_REQUEST, DBT_RUN_STORAGE_LIMIT
    global PIPELINE_DUCKDB_MEMORY_LIMIT, PIPELINE_DUCKDB_TEMP_DIR
    global PIPELINE_DUCKDB_MAX_TEMP_SIZE, DUCKDB_EXTENSION_DIR
    global WORKSPACE_DB_URL
    global DATA_WRITER_CHUNK_ROWS
    global \
        AWS_ACCESS_KEY_ID, \
        AWS_SECRET_ACCESS_KEY, \
        AWS_ENDPOINT_URL, \
        AWS_REGION, \
        S3_BUCKET
    global TRANSFORM_REPO_URL, TRANSFORM_GIT_USERNAME, TRANSFORM_GIT_TOKEN

    CUSTOMER_SLUG = _require("CUSTOMER_SLUG")
    FAIRTIER_API_URL = _require("FAIRTIER_API_URL")
    POLL_INTERVAL_SECONDS = _int("POLL_INTERVAL_SECONDS", 60)
    DLT_STATE_DIR = os.environ.get("DLT_STATE_DIR", "/dlt-state")
    HEALTHZ_PORT = _int("HEALTHZ_PORT", 8080)
    PIPELINE_MAX_RETRIES = _int("PIPELINE_MAX_RETRIES", 2)
    PIPELINE_RETRY_BASE_DELAY = _int("PIPELINE_RETRY_BASE_DELAY", 30)
    SNAPSHOT_URL = os.environ.get("SNAPSHOT_URL", "")
    PIPELINES_DIR = _require("PIPELINES_DIR")
    AGE_KEY_FILE = os.environ.get("AGE_KEY_FILE", "")
    ICEBERG_LOAD_CHUNK_ROWS = _int("ICEBERG_LOAD_CHUNK_ROWS", 200_000)
    ICEBERG_LOAD_COMMIT_EVERY = _int("ICEBERG_LOAD_COMMIT_EVERY", 20)
    ICEBERG_CREDENTIAL_REFRESH_SECONDS = _int("ICEBERG_CREDENTIAL_REFRESH_SECONDS", 900)
    PIPELINE_SUBPROCESS = os.environ.get("PIPELINE_SUBPROCESS", "1").lower() not in (
        "0",
        "false",
        "no",
    )
    PIPELINE_RUN_TIMEOUT_SECONDS = _int("PIPELINE_RUN_TIMEOUT_SECONDS", 21_600)
    SOURCE_TEST_POLL_SECONDS = _int("SOURCE_TEST_POLL_SECONDS", 10)
    SOURCE_TEST_TIMEOUT_SECONDS = _int("SOURCE_TEST_TIMEOUT_SECONDS", 60)
    WORKFLOW_CANCEL_POLL_SECONDS = max(0, _int("WORKFLOW_CANCEL_POLL_SECONDS", 15))
    SOURCE_TEST_SUBPROCESS = os.environ.get(
        "SOURCE_TEST_SUBPROCESS", "1"
    ).lower() not in (
        "0",
        "false",
        "no",
    )
    TRANSFORMATION_RUN_TIMEOUT_SECONDS = _int(
        "TRANSFORMATION_RUN_TIMEOUT_SECONDS", 7_200
    )
    DBT_RUNNER_ADDR = os.environ.get("DBT_RUNNER_ADDR", "")
    DBT_RUN_MODE = os.environ.get("DBT_RUN_MODE", "")
    DBT_RUN_NAMESPACE = os.environ.get("DBT_RUN_NAMESPACE", "fairtier-transform")
    DBT_RUN_IMAGE = os.environ.get("DBT_RUN_IMAGE", "")
    DBT_RUN_SERVICE_ACCOUNT = os.environ.get("DBT_RUN_SERVICE_ACCOUNT", "dbt-run")
    DBT_RUN_TOKEN_AUDIENCE = os.environ.get("DBT_RUN_TOKEN_AUDIENCE", "")
    DBT_RUN_LAKEKEEPER_URL = os.environ.get("DBT_RUN_LAKEKEEPER_URL", "")
    DBT_RUN_MEMORY_REQUEST = os.environ.get("DBT_RUN_MEMORY_REQUEST", "32Mi")
    DBT_RUN_MEMORY_LIMIT = os.environ.get("DBT_RUN_MEMORY_LIMIT", "")
    DBT_RUN_CPU_REQUEST = os.environ.get("DBT_RUN_CPU_REQUEST", "10m")
    DBT_RUN_CPU_LIMIT = os.environ.get("DBT_RUN_CPU_LIMIT", "1")
    DBT_RUN_TMP_SIZE = os.environ.get("DBT_RUN_TMP_SIZE", "6Gi")
    DBT_RUN_NETWORK_CHECK = os.environ.get("DBT_RUN_NETWORK_CHECK", "")
    DBT_RUN_START_SECONDS = _int("DBT_RUN_START_SECONDS", 300)
    DBT_RUN_STORAGE_REQUEST = os.environ.get("DBT_RUN_STORAGE_REQUEST", "64Mi")
    DBT_RUN_STORAGE_LIMIT = os.environ.get("DBT_RUN_STORAGE_LIMIT", "7Gi")
    if DBT_RUN_MODE not in ("", "pod", "container"):
        raise ValueError(f"DBT_RUN_MODE must be pod or container, not {DBT_RUN_MODE!r}")
    if DBT_RUN_MODE == "pod":
        _check_run_pod()
    PIPELINE_DUCKDB_MEMORY_LIMIT = os.environ.get(
        "PIPELINE_DUCKDB_MEMORY_LIMIT", "512MB"
    )
    PIPELINE_DUCKDB_TEMP_DIR = os.environ.get("PIPELINE_DUCKDB_TEMP_DIR", "")
    PIPELINE_DUCKDB_MAX_TEMP_SIZE = os.environ.get(
        "PIPELINE_DUCKDB_MAX_TEMP_SIZE", "4GB"
    )
    DUCKDB_EXTENSION_DIR = os.environ.get("DUCKDB_EXTENSION_DIR", "")
    WORKSPACE_DB_URL = os.environ.get("WORKSPACE_DB_URL", "")
    DATA_WRITER_CHUNK_ROWS = _int("DATA_WRITER_CHUNK_ROWS", 100_000)

    AWS_ACCESS_KEY_ID = _require("AWS_ACCESS_KEY_ID")
    AWS_SECRET_ACCESS_KEY = _require("AWS_SECRET_ACCESS_KEY")
    AWS_ENDPOINT_URL = _require("AWS_ENDPOINT_URL")
    AWS_REGION = _require("AWS_REGION")
    S3_BUCKET = _require("S3_BUCKET")

    # Transformations (optional — hosted-repo fallback for dbt transformations)
    TRANSFORM_REPO_URL = os.environ.get("TRANSFORM_REPO_URL", "")
    TRANSFORM_GIT_USERNAME = os.environ.get("TRANSFORM_GIT_USERNAME", "")
    TRANSFORM_GIT_TOKEN = os.environ.get("TRANSFORM_GIT_TOKEN", "")

    # Filesystem destination: bucket URL for S3/R2 storage.
    os.environ.setdefault("DESTINATION__FILESYSTEM__BUCKET_URL", f"s3://{S3_BUCKET}")

    # Filesystem credentials: dlt needs these to pass S3 endpoint and region
    # through to PyIceberg's catalog IO (used when writing Iceberg metadata).
    os.environ.setdefault(
        "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID", AWS_ACCESS_KEY_ID
    )
    os.environ.setdefault(
        "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_SECRET_ACCESS_KEY",
        AWS_SECRET_ACCESS_KEY,
    )
    os.environ.setdefault(
        "DESTINATION__FILESYSTEM__CREDENTIALS__ENDPOINT_URL", AWS_ENDPOINT_URL
    )
    os.environ.setdefault(
        "DESTINATION__FILESYSTEM__CREDENTIALS__REGION_NAME", AWS_REGION
    )

    # Bound extract- and normalize-stage memory so peak RSS is a function of
    # the chunk size, not the dataset size. Without this a source that yields a
    # large Arrow table makes dlt write a single million-row parquet row group,
    # and normalize (which rewrites one row group at a time) reads that whole
    # group into RAM — enough to OOM a small worker before the load stage even
    # starts. Capping the parquet row-group size makes normalize's per-read (and
    # the load scanner's) working set a function of the cap, not the data size.
    # This is the GLOBAL `data_writer` section on purpose: the extract writer
    # resolves its parquet config under `sources.*` and falls back to the global
    # section — a stage-scoped `EXTRACT__`/`NORMALIZE__` prefix is silently
    # ignored there (verified against dlt 1.22). We deliberately leave
    # buffer_max_items at dlt's default (5000): raising it would only *increase*
    # memory for row/dict sources, and the row-group cap already bounds the
    # Arrow path. setdefault so an explicit dlt env override still wins. See
    # iceberg_stream.py for the matching load-stage bound.
    if DATA_WRITER_CHUNK_ROWS > 0:
        os.environ.setdefault(
            "DATA_WRITER__ROW_GROUP_SIZE", str(DATA_WRITER_CHUNK_ROWS)
        )

    # Iceberg REST catalog config — dlt requires a single JSON env var for
    # dict-typed config (individual __-nested env vars are not resolved).
    catalog_uri = f"{LAKEKEEPER_URL}/catalog"
    catalog_config: dict[str, str] = {
        "type": "rest",
        "uri": catalog_uri,
        "warehouse": LAKEKEEPER_WAREHOUSE,
    }
    if OIDC_CLIENT_ID and OIDC_CLIENT_SECRET and OIDC_TOKEN_URL:
        catalog_config["oauth2-server-uri"] = OIDC_TOKEN_URL
        catalog_config["credential"] = f"{OIDC_CLIENT_ID}:{OIDC_CLIENT_SECRET}"
    os.environ.setdefault(
        "ICEBERG_CATALOG__ICEBERG_CATALOG_CONFIG",
        json.dumps(catalog_config),
    )
    os.environ.setdefault("ICEBERG_CATALOG__ICEBERG_CATALOG_TYPE", "rest")
