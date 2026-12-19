"""Making the worker's clone of a dbt repo ready for dbt-oss v2 on the box.

The worker builds from a fresh clone in a temp dir, so what it writes here
never reaches the customer's repository. Four edits:

- catalogs.yml: the `lake` Iceberg REST catalog, pointing at the box's
  Lakekeeper with vended credentials. The worker owns that one entry: a
  repo's own `lake` (a BYO setup pointing at the box from a laptop) is
  replaced, its other catalogs are kept.
- dbt_project.yml flags: `use_catalogs_v2` and a project-wide
  `+catalog_name: lake`, only when the repo doesn't set them, so a project
  written for dbt 1.x builds unchanged.
- on-run-start hooks, ahead of the repo's own: DuckDB settings that must be
  GLOBAL, and a check that fails the run if a memory bound did not take.
  dbt applies the profile's `settings:` as plain SETs on a connection it
  then closes; for an extension setting that SET is session-scoped, so it
  never reaches the statements that write. A hook's SET GLOBAL does.
- a macro, dbt's own `duckdb__create_table_as` with one change: the tables
  it creates in an Iceberg catalog get `write.parquet.row-group-size`
  (dbt_macros/create_table_as.sql says why). Not when the project defines
  that macro itself: its own wins, and gets DuckDB's default.
"""

from __future__ import annotations

import logging
import os
import re
from importlib import resources
from typing import Any

import yaml

from dlt_worker import config

logger = logging.getLogger(__name__)

CATALOG_NAME = "lake"
SECRET_NAME = "lakekeeper"

_SIZE = re.compile(r"^\d+(\.\d+)?\s*[KMGT]?i?B$", re.IGNORECASE)


def _lake_catalog() -> dict[str, Any]:
    duckdb: dict[str, Any] = {
        "endpoint": f"{config.LAKEKEEPER_URL}/catalog",
        "warehouse": config.LAKEKEEPER_WAREHOUSE,
        "secret": SECRET_NAME,
        "authorization_type": "OAUTH2",
        "access_delegation_mode": "VENDED_CREDENTIALS",
    }
    if config.DBT_STAGE_CREATE_TABLES:
        duckdb["stage_create_tables"] = True
    return {
        "name": CATALOG_NAME,
        "type": "iceberg_rest",
        "table_format": "iceberg",
        "config": {"duckdb": duckdb},
    }


def _guard(name: str, expected: str) -> str:
    return (
        f"SELECT CASE WHEN current_setting('{name}') <> {expected} "
        f"THEN error('dlt-worker: DuckDB setting {name} did not take effect') END"
    )


# Also in the profile's settings, which apply when dbt opens the database; here
# again, and checked, in case a later connection doesn't get them. Once off,
# DuckDB refuses to turn it on again while the database runs. A community extension is native code anybody may
# publish, and a project could INSTALL and LOAD one.
_NO_COMMUNITY_EXTENSIONS = "SET GLOBAL allow_community_extensions = false"


# DuckDB 2.0 trusts a Parquet file's min/max to bound every DOUBLE unless the
# file counts its NaNs. pyarrow (dlt, PyIceberg) and DuckDB 1.5 write no count
# and leave NaN out of min/max, so without this `isnan(x)` or `x > 100` skip
# the NaN rows of such files. DuckFlight sets the same.
_PARQUET_CAN_HAVE_NAN = "SET GLOBAL parquet_can_have_nan = true"


def _run_start_hooks() -> list[str]:
    hooks: list[str] = [
        _NO_COMMUNITY_EXTENSIONS,
        _guard("allow_community_extensions", "false"),
        _PARQUET_CAN_HAVE_NAN,
        _guard("parquet_can_have_nan", "true"),
    ]
    size = config.DBT_S3_UPLOADER_MAX_FILESIZE
    if size:
        if not _SIZE.match(size):
            raise ValueError(f"DBT_S3_UPLOADER_MAX_FILESIZE is not a size: {size!r}")
        hooks.append(f"SET GLOBAL s3_uploader_max_filesize = '{size}'")
        hooks.append(_guard("s3_uploader_max_filesize", f"'{size}'"))
    threads = config.DBT_DUCKDB_THREADS
    if threads:
        if not threads.isdigit():
            raise ValueError(f"DBT_DUCKDB_THREADS is not an integer: {threads!r}")
        hooks.append(_guard("threads", threads))
    return hooks


def _check_link(project_dir: str, path: str) -> None:
    """Refuse a file the repo committed as a link out of the clone.

    The worker reads and rewrites these files. Through a link it would
    read, or overwrite, a file of the worker's own: anything the repo
    points it at. A link within the clone is fine to read; _write_yaml
    replaces it with a file of its own.
    """
    if not os.path.islink(path):
        return
    root = os.path.realpath(project_dir)
    target = os.path.realpath(path)
    if not target.startswith(root + os.sep):
        raise RuntimeError(
            f"{os.path.relpath(path, project_dir)} is a link to outside the repository"
        )


def _write_yaml(path: str, data: dict[str, Any]) -> None:
    if os.path.lexists(path):
        os.unlink(path)  # never write through a link the repo committed
    with open(path, "w") as f:
        yaml.safe_dump(data, f, sort_keys=False)


def _write_catalogs(project_dir: str) -> None:
    path = os.path.join(project_dir, "catalogs.yml")
    _check_link(project_dir, path)
    existing: dict[str, Any] = {}
    if os.path.exists(path):
        with open(path) as f:
            existing = yaml.safe_load(f) or {}
    others = [
        c
        for c in existing.get("catalogs") or []
        if not (isinstance(c, dict) and c.get("name") == CATALOG_NAME)
    ]
    existing["catalogs"] = [*others, _lake_catalog()]
    _write_yaml(path, existing)


_MACRO_FILE = "_dlt_worker_create_table_as.sql"
_OWN_CREATE_TABLE_AS = re.compile(r"macro\s+duckdb__create_table_as\b")


def _macro_dirs(project_dir: str, project: dict[str, Any]) -> list[str]:
    """The project's macro directories that lie inside the clone."""
    paths = project.get("macro-paths")
    if paths is None:
        paths = ["macros"]
    elif isinstance(paths, str):
        paths = [paths]
    root = os.path.realpath(project_dir)
    dirs = []
    for p in paths:
        d = os.path.realpath(os.path.join(project_dir, str(p)))
        if d == root or d.startswith(root + os.sep):
            dirs.append(d)
    return dirs


def _defines_create_table_as(dirs: list[str]) -> bool:
    for top in dirs:
        for root, _, files in os.walk(top):
            for name in files:
                if not name.endswith(".sql"):
                    continue
                with open(os.path.join(root, name), errors="replace") as f:
                    if _OWN_CREATE_TABLE_AS.search(f.read()):
                        return True
    return False


def _iceberg_options() -> str:
    rows = config.DBT_ICEBERG_ROW_GROUP_SIZE
    if not rows:
        return ""
    if not rows.isdigit() or int(rows) == 0:
        raise ValueError(f"DBT_ICEBERG_ROW_GROUP_SIZE is not a row count: {rows!r}")
    return f"'write.parquet.row-group-size' = '{int(rows)}'"


def _write_create_table_as(project_dir: str, project: dict[str, Any]) -> None:
    options = _iceberg_options()
    if not options:
        return
    dirs = _macro_dirs(project_dir, project)
    if not dirs:
        logger.warning(
            "The project has no macro directory inside the repository: its tables"
            " get DuckDB's Iceberg row groups of 128 MB, which need more memory"
        )
        return
    if _defines_create_table_as(dirs):
        logger.warning(
            "The project defines duckdb__create_table_as: its tables get DuckDB's"
            " Iceberg row groups of 128 MB, which need more memory to write"
        )
        return
    macro = (
        resources.files("dlt_worker")
        .joinpath("dbt_macros/create_table_as.sql")
        .read_text()
        .replace("__ICEBERG_OPTIONS__", options)
    )
    os.makedirs(dirs[0], exist_ok=True)
    target = os.path.join(dirs[0], _MACRO_FILE)
    if os.path.lexists(target):
        os.unlink(target)  # never write through a link the repo committed
    with open(target, "w") as f:
        f.write(macro)


def prepare_project(project_dir: str) -> None:
    """Edit the clone in project_dir in place for a v2 build on the box."""
    path = os.path.join(project_dir, "dbt_project.yml")
    _check_link(project_dir, path)
    if not os.path.exists(path):
        raise RuntimeError("dbt_project.yml not found at the repository root")
    with open(path) as f:
        project: dict[str, Any] = yaml.safe_load(f) or {}

    flags = project.get("flags") or {}
    flags.setdefault("use_catalogs_v2", True)
    project["flags"] = flags

    name = project.get("name")
    if name:
        models = project.get("models") or {}
        root = models.get(name) or {}
        if "+catalog_name" not in root and "catalog_name" not in root:
            root["+catalog_name"] = CATALOG_NAME
        models[name] = root
        project["models"] = models

    existing = project.get("on-run-start") or []
    if isinstance(existing, str):
        existing = [existing]
    project["on-run-start"] = [*_run_start_hooks(), *existing]

    _write_yaml(path, project)
    _write_catalogs(project_dir)
    _write_create_table_as(project_dir, project)

    stale = os.path.join(project_dir, "target", "run_results.json")
    if os.path.exists(stale):
        os.remove(stale)
