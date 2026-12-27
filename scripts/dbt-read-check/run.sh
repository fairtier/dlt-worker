#!/usr/bin/env bash
# Checks that what dbt writes through a worker image is read the same by the
# workspace's other readers, on a table whose partitioning changed between
# dbt runs and from which dbt then deleted rows. See README.md here.
#
#   scripts/dbt-read-check/run.sh [worker-image]
#
# Needs Docker and network access (images, PyPI, DuckDB extensions). Starts
# its own catalog and object store and removes them, volumes included.
set -euo pipefail

IMAGE=${1:-dlt-worker:local}
RILL_DUCKDB=${RILL_DUCKDB:-1.5.5}          # the DuckDB inside the Rill box pin
DUCKFLIGHT_DUCKDB=${DUCKFLIGHT_DUCKDB:-2.0.1}
PYICEBERG=${PYICEBERG:-0.12.0}             # iceberg-maintenance's PyIceberg
MAINTENANCE=${MAINTENANCE:-ghcr.io/fairtier/iceberg-maintenance:0.15.1}
export DUCKFLIGHT_VERSION=${DUCKFLIGHT_VERSION:-0.5.1}
# The partitioning of dbt's tables before its 2nd and 3rd run. DuckDB 1.5.6
# can't delete at all from a table that went from (g) to (g, h); with
# SECOND_SPEC= it stays at (g), which 1.5.6 deletes from, wrongly.
FIRST_SPEC=${FIRST_SPEC-g}
SECOND_SPEC=${SECOND_SPEC-g, h}

cd "$(dirname "$0")"
NET=dbt-read-check_default
compose() { docker compose -f compose.yml "$@"; }
trap 'compose down -v >/dev/null 2>&1 || true' EXIT

compose down -v >/dev/null 2>&1 || true
compose up -d --wait >/dev/null

py() {
  docker run --rm --network "$NET" -v "$PWD:/check:ro" -v dbt-read-check-uv:/root/.cache/uv \
    ghcr.io/astral-sh/uv:python3.12-bookworm-slim uv run -q --no-project "$@"
}
writer() { py --with duckdb=="$DUCKFLIGHT_DUCKDB" --with "pyiceberg[pyarrow]==$PYICEBERG" /check/readers.py "$@"; }
dbt() {
  echo "dbt build ($IMAGE)"
  docker run --rm --network "$NET" -v "$PWD/project:/project:ro" \
    -v "$PWD/dbt_build.py:/dbt_build.py:ro" --entrypoint python "$IMAGE" /dbt_build.py
}

fail=0
writer setup
dbt || fail=1                         # spec 0: unpartitioned
[ -z "$FIRST_SPEC" ] || writer repartition "$FIRST_SPEC"
writer batch 2
dbt || fail=1                         # spec 1
[ -z "$SECOND_SPEC" ] || writer repartition "$SECOND_SPEC"
writer batch 3
dbt || fail=1                         # spec 2
writer batch 4
dbt || fail=1                         # deletes rows in files of every spec
read_all() {
  py --with duckdb=="$DUCKFLIGHT_DUCKDB" /check/readers.py read duckdb "$@" || fail=1
  py --with duckdb=="$RILL_DUCKDB" /check/readers.py read duckdb "$@" || fail=1
  py --with "pyiceberg[pyarrow]==$PYICEBERG" /check/readers.py read pyiceberg "$@" || fail=1
  py --with adbc-driver-flightsql --with pyarrow /check/readers.py read duckflight "$@" || fail=1
}
echo "== after dbt"
read_all

# The bug this guards against: PyIceberg rewrites a data file dbt deleted from
# and, if it missed dbt's deletes, writes the deleted rows back for everyone.
echo "== after a PyIceberg delete of id 1"
if writer pyiceberg-delete; then
  read_all --deleted-1
else
  echo "PyIceberg could not delete"; fail=1
fi

echo "== iceberg-maintenance ($MAINTENANCE)"
mapfile -t heads < <(writer heads)
if ! out=$(docker run --rm --network "$NET" \
  -e CATALOG_URI=http://lakekeeper:8181/catalog -e WAREHOUSE=demo \
  -e OIDC_CLIENT_ID=local -e OIDC_CLIENT_SECRET=local -e OIDC_TOKEN_URL=http://token:8080/token \
  -e AWS_ENDPOINT_URL=http://minio:9000 -e AWS_ACCESS_KEY_ID=minio-root-user \
  -e AWS_SECRET_ACCESS_KEY=minio-root-password -e AWS_REGION=local-01 \
  -e ORPHAN_SWEEP_MODE=dry-run -e MIN_INPUT_FILES=2 -e MIN_DELETE_FILES=1 \
  "$MAINTENANCE" 2>&1); then
  fail=1
fi
echo "$out" | tail -n 25
# Since 0.15.0 maintenance applies dbt's deletes itself and drops the delete
# files; MIN_DELETE_FILES=1 makes every model with one due. Since 0.15.1 the
# swap is one `replace` snapshot (readers.py compacted).
for m in inc_delete_insert inc_merge; do
  grep -Eq "main_marts.$m: compaction: compacted .*, applying and dropping" <<<"$out" \
    || { echo "iceberg-maintenance did not compact $m and drop its deletes: check what it did"; fail=1; }
done
echo "== after iceberg-maintenance"
read_all --deleted-1
writer compacted --deleted-1 "${heads[@]}" || fail=1

# Memory: the shape of a staging model over a dlt-loaded table many times
# DuckDB's memory limit, two models at once, under a run pod's bounds
# (workspace-gitops charts/dlt: dbtRun.memoryLimit, DuckDB gets that less
# 384Mi, one CPU). DuckDB 2.0's Iceberg writer held a 128 MB row group per
# writer here and ran out of memory where 1.5 spilled and finished.
if [ "${MEMORY_ROWS:-20000000}" -gt 0 ]; then
  echo "== memory: ${MEMORY_ROWS:-20000000} rows, pod ${POD_MEMORY:-576m}, DuckDB ${DUCKDB_MEMORY:-192MB}, ${DUCKDB_THREADS:-2} threads"
  docker run --rm --network "$NET" -v "$PWD:/check:ro" -v dbt-read-check-uv:/root/.cache/uv -w /check \
    ghcr.io/astral-sh/uv:python3.12-bookworm-slim uv run -q --no-project \
    --with duckdb=="$DUCKFLIGHT_DUCKDB" --with "pyiceberg[pyarrow]==$PYICEBERG" \
    /check/gen_trips.py "${MEMORY_ROWS:-20000000}"
  docker run --rm --network "$NET" --memory "${POD_MEMORY:-576m}" --memory-swap "${POD_MEMORY:-576m}" \
    --cpus 1 -e DBT_ICEBERG_ROW_GROUP_SIZE -e DBT_DUCKDB_MEMORY_LIMIT="${DUCKDB_MEMORY:-192MB}" -e DBT_DUCKDB_THREADS="${DUCKDB_THREADS:-2}" \
    -v "$PWD/project-memory:/project:ro" -v "$PWD/dbt_build.py:/dbt_build.py:ro" \
    --entrypoint python "$IMAGE" /dbt_build.py || fail=1
  # Passing because the tables are small or memory is ample proves nothing:
  # check that the worker's row-group property reached the tables.
  writer row-groups main_staging.stg_trips main_staging.trips_by_zone || fail=1
fi

if [ "$fail" -ne 0 ]; then echo "FAILED"; exit 1; fi
echo "PASSED"
