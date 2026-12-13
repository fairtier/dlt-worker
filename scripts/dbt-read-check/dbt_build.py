"""One `dbt build` of ./project through the worker's own build_project.

Runs inside a dlt-worker image (run.sh mounts this file and the project), so
the dbt binary, the DuckDB driver and its extensions are the image's.
"""

import os
import shutil
import sys
import tempfile

from dlt_worker import config

config.LAKEKEEPER_URL = "http://lakekeeper:8181"
config.LAKEKEEPER_WAREHOUSE = "demo"
config.OIDC_CLIENT_ID = "local"
config.OIDC_CLIENT_SECRET = "local"
config.OIDC_TOKEN_URL = "http://token:8080/token"
# The DuckDB bounds a run pod gets, when run.sh passes them.
for name in (
    "DBT_DUCKDB_MEMORY_LIMIT",
    "DBT_DUCKDB_THREADS",
    "DBT_DUCKDB_MAX_TEMP_SIZE",
    "DBT_S3_UPLOADER_MAX_FILESIZE",
    "DBT_ICEBERG_ROW_GROUP_SIZE",
):
    if name in os.environ:
        setattr(config, name, os.environ[name])

from dlt_worker.transformation_runner import build_project

tmp = tempfile.mkdtemp()
clone = f"{tmp}/repo"
shutil.copytree("/project", clone)
res = build_project(clone, tmp, "")
for node in res.nodes:
    print(f"  {node['name']}: {node['status']} {node.get('message') or ''}".rstrip())
# What the run pod's memory limit is measured against.
try:
    with open("/sys/fs/cgroup/memory.peak") as f:
        print(f"  memory.peak: {int(f.read()) >> 20} MiB")
except OSError:
    pass
if res.returncode:
    print(res.tail)
    print(res.reason)
sys.exit(res.returncode)
