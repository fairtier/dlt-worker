"""Tests for env-var configuration, focused on the memory bounds it injects."""

from __future__ import annotations

import glob
import os
import tempfile
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dlt_worker import config

# Minimal set of required env vars so config.load() doesn't sys.exit.
_REQUIRED = {
    "CUSTOMER_SLUG": "acme",
    "FAIRTIER_API_URL": "https://api.example",
    "LAKEKEEPER_URL": "https://lk.example",
    "AWS_ACCESS_KEY_ID": "key",
    "AWS_SECRET_ACCESS_KEY": "secret",
    "AWS_ENDPOINT_URL": "https://acc.r2.cloudflarestorage.com",
    "AWS_REGION": "auto",
    "S3_BUCKET": "ft-acme",
    # Required since 0.9.0: the pipelines checkout is the only source of
    # definitions, so a worker without one has nothing to schedule.
    "PIPELINES_DIR": "/pipelines",
}

_ROW_GROUP_KEY = "DATA_WRITER__ROW_GROUP_SIZE"


@pytest.fixture
def clean_env() -> Iterator[None]:
    """Isolate os.environ AND config's module globals: config.load() injects
    env keys via setdefault (bypassing monkeypatch) and mutates config's
    UPPER_CASE module attrs — both leak into later tests if not restored."""
    saved_env = dict(os.environ)
    saved_cfg = {k: getattr(config, k) for k in dir(config) if k.isupper()}
    for key in list(os.environ):
        if "DATA_WRITER" in key or key == "DATA_WRITER_CHUNK_ROWS":
            del os.environ[key]
    os.environ.update(_REQUIRED)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved_env)
        for key, value in saved_cfg.items():
            setattr(config, key, value)


def test_default_sets_global_row_group_cap(clean_env: None) -> None:
    config.load()

    assert config.DATA_WRITER_CHUNK_ROWS == 100_000
    # Deliberately the GLOBAL data_writer section — the extract writer resolves
    # its parquet config under sources.* and ignores stage-scoped prefixes.
    assert os.environ[_ROW_GROUP_KEY] == "100000"


def test_zero_disables_the_bound(clean_env: None) -> None:
    os.environ["DATA_WRITER_CHUNK_ROWS"] = "0"

    config.load()

    assert _ROW_GROUP_KEY not in os.environ


def test_explicit_dlt_override_wins(clean_env: None) -> None:
    os.environ[_ROW_GROUP_KEY] = "12345"

    config.load()

    # setdefault must not clobber an operator-provided value.
    assert os.environ[_ROW_GROUP_KEY] == "12345"


def test_real_pipeline_row_groups_are_bounded(clean_env: None) -> None:
    """The guarantee, exercised against real dlt: even a source that yields one
    huge Arrow table in a single item is written and re-normalized in bounded
    row groups, so normalize never reads more than the cap into RAM.

    This is an end-to-end check on purpose — it is what caught that the
    stage-scoped `EXTRACT__`/`NORMALIZE__` prefixes were silently ignored.
    """
    import dlt

    cap = 1_000
    os.environ["DATA_WRITER_CHUNK_ROWS"] = str(cap)
    config.load()

    n = 250_000
    big = pa.table(
        {
            "id": pa.array(range(n), type=pa.int64()),
            "v": pa.array([f"x{i}" for i in range(n)]),
        }
    )

    @dlt.resource(name="big")
    def one_big_table() -> Any:
        yield big

    tmp = tempfile.mkdtemp()
    pipe = dlt.pipeline(
        pipeline_name="memcheck",
        destination=dlt.destinations.filesystem(bucket_url="file://" + tmp + "/out"),
        dataset_name="ds",
        pipelines_dir=tmp,
    )
    # extract → normalize; inspect the intermediate parquet before it is cleaned
    pipe.extract(one_big_table())
    pipe.normalize()

    max_rg = 0
    files = 0
    for f in glob.glob(tmp + "/**/*.parquet", recursive=True):
        md = pq.ParquetFile(f).metadata
        files += 1
        for i in range(md.num_row_groups):
            max_rg = max(max_rg, md.row_group(i).num_rows)

    assert files > 0, "no parquet produced — test wiring broken"
    assert max_rg <= cap, f"row group {max_rg} exceeds cap {cap}; normalize would OOM"


def test_malformed_int_env_var_exits_cleanly(
    clean_env: None, capsys: pytest.CaptureFixture[str]
) -> None:
    """B9: a typo'd integer env var must produce the clean FATAL message
    _require gives, not a raw int() traceback."""
    os.environ["POLL_INTERVAL_SECONDS"] = "sixty"

    with pytest.raises(SystemExit) as exc_info:
        config.load()

    assert exc_info.value.code == 1
    err = capsys.readouterr().err
    assert "FATAL" in err
    assert "POLL_INTERVAL_SECONDS" in err
    assert "sixty" in err


def test_load_takes_pg_env_out_of_the_environment(
    clean_env: None, capsys: pytest.CaptureFixture[str]
) -> None:
    """libpq fills a missing password from PGPASSWORD in every process that
    inherits it, so a user's sql_database connection string without one
    would get the worker's own database password. load() keeps the values
    for workspace_db and removes every PG* variable before anything runs."""
    import subprocess
    import sys

    os.environ["PGPASSWORD"] = "worker-db-secret"
    os.environ["PGUSER"] = "dlt_worker"
    os.environ["PGSOMETHING_UNKNOWN"] = "x"

    config.load()

    assert not [k for k in os.environ if k.startswith("PG")]
    # An unmapped one is named on the way out, never its value.
    err = capsys.readouterr().err
    assert "PGSOMETHING_UNKNOWN" in err
    assert "worker-db-secret" not in err
    assert config.WORKSPACE_DB_PG_PARAMS == {
        "password": "worker-db-secret",
        "user": "dlt_worker",
    }
    child = subprocess.run(
        [sys.executable, "-c", "import os; print(os.environ.get('PGPASSWORD', ''))"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert child.stdout.strip() == ""

    # A spawned run child calls load() again with nothing left to take; the
    # values already taken stay.
    config.load()
    assert config.WORKSPACE_DB_PG_PARAMS["password"] == "worker-db-secret"
