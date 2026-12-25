#!/usr/bin/env bash
# How a Postgres merge into Iceberg behaves inside the worker's memory limit.
# See README.md here.
#
#   run.sh up                         start source, catalog, object store
#   run.sh seed <rows>                (re)create the source table
#   run.sh seed-many <rows>           orders_a/b/c, for TABLES (see README)
#   run.sh three                      the 3-table append of orders_a/b/c, fresh
#   run.sh run <append|replace|merge> [sqlalchemy|pyarrow]
#   run.sh update <uniform|recent> <n> change n source rows
#   run.sh reset                      drop the destination tables and dlt state
#   run.sh down                       remove everything, volumes included
#
# BENCH names the dataset and state (default shop). TABLES lists the
# source tables of the pipeline (default orders). LOAD_WORKERS sets dlt's
# load.workers (default: dlt's, 20) for images before 0.26.0, which pins it
# to 1. IMAGE, MEMORY,
# MEMORY_REQUEST, CPUS, CPUSET and TIMEOUT override the defaults,
# which are the dlt chart's (workspace-gitops charts/dlt/values.yaml).
set -euo pipefail

IMAGE=${IMAGE:-ghcr.io/fairtier/dlt-worker:0.24.4}
MEMORY=${MEMORY:-640m}          # resources.limits.memory
MEMORY_REQUEST=${MEMORY_REQUEST:-208m}
CPUS=${CPUS:-1}                 # resources.limits.cpu
# The machine has 2 vCPUs, and thread pools (PyIceberg's, Arrow's) size
# themselves from the CPUs a process may run on, not from the CPU limit.
CPUSET=${CPUSET:-0,1}
TIMEOUT=${TIMEOUT:-21600}       # pipelineRun.timeoutSeconds

cd "$(dirname "$0")"
NET=pg-merge-bench_default
# Runs with different BENCH names keep their own dataset and dlt state, so
# they can run side by side against one source.
BENCH_GIVEN=${BENCH:-}
BENCH=${BENCH:-shop}
STATE=pg-merge-bench-state-$BENCH
compose() { docker compose -f compose.yml "$@"; }
psql_src() { compose exec -T source psql -U postgres -d shop -v ON_ERROR_STOP=1 "$@"; }

fresh_state() {
  docker volume rm -f "$STATE" >/dev/null
  docker volume create "$STATE" >/dev/null
  docker run --rm --user 0 -v "$STATE:/s" --entrypoint chown "$IMAGE" 1000:1000 /s
}

worker() {
  docker run --rm --network "$NET" \
    --memory "$MEMORY" --memory-swap "$MEMORY" --memory-reservation "$MEMORY_REQUEST" \
    --cpus "$CPUS" --cpuset-cpus "$CPUSET" \
    -v "$PWD:/bench:ro" -v "$STATE:/dlt-state" \
    -e CUSTOMER_SLUG=bench -e FAIRTIER_API_URL=http://unused.invalid \
    -e PIPELINES_DIR=/tmp -e DLT_STATE_DIR=/dlt-state \
    -e LAKEKEEPER_URL=http://lakekeeper:8181 -e LAKEKEEPER_WAREHOUSE=demo \
    -e AWS_ACCESS_KEY_ID=minio-root-user -e AWS_SECRET_ACCESS_KEY=minio-root-password \
    -e AWS_ENDPOINT_URL=http://minio:9000 -e AWS_REGION=local-01 -e S3_BUCKET=warehouse \
    -e LOAD__DELETE_COMPLETED_JOBS=true \
    -e PIPELINE_RUN_TIMEOUT_SECONDS="$TIMEOUT" \
    -e BENCH_DATASET="$BENCH" -e BENCH_TABLES="${TABLES:-orders}" \
    ${LOAD_WORKERS:+-e LOAD__WORKERS="$LOAD_WORKERS"} -e BENCH_TRACE="${BENCH_TRACE:-}" \
    -e SOURCE_URL=postgresql://postgres:postgres@source:5432/shop \
    --entrypoint python "$IMAGE" /bench/bench.py "$@"
}

case ${1:-} in
  up)
    compose up -d --wait >/dev/null
    echo "cpus: $(nproc), image: $IMAGE, memory: $MEMORY (request $MEMORY_REQUEST), cpus limit: $CPUS"
    ;;
  seed)
    psql_src -v rows="${2:?rows}" <seed.sql
    ;;
  run)
    docker volume inspect "$STATE" >/dev/null 2>&1 || fresh_state
    since=$(($(date +%s) * 1000))
    # The run's log goes to stdout; its result lines also to results.log.
    worker run "${2:?disposition}" --backend "${3:-sqlalchemy}" 2>&1 |
      sed -u "s/^BENCH /BENCH $BENCH /" | tee >(grep --line-buffered '^BENCH' >>results.log)
    worker stats "$since" | grep '^STATS' | sed "s/^STATS /STATS $BENCH /" | tee -a results.log
    ;;
  seed-many)
    # orders_a, orders_b, orders_c: copies of the first <rows> rows of orders,
    # for one pipeline that loads three tables (TABLES=orders_a,orders_b,orders_c).
    for t in orders_a orders_b orders_c; do
      psql_src -c "DROP TABLE IF EXISTS $t" \
        -c "CREATE TABLE $t (LIKE orders INCLUDING ALL)" \
        -c "INSERT INTO $t SELECT * FROM orders WHERE id <= ${2:?rows}" \
        -c "VACUUM ANALYZE $t" >/dev/null
    done
    psql_src -c "SELECT count(*) FROM orders_a"
    ;;
  three)
    # One pipeline loading orders_a, orders_b and orders_c (seed-many) with
    # the pyarrow backend, into a fresh dataset (default BENCH three): the
    # case dlt's default of 20 load workers OOM-killed at 640Mi (README).
    export TABLES=orders_a,orders_b,orders_c BENCH=${BENCH_GIVEN:-three}
    "$PWD/run.sh" reset
    "$PWD/run.sh" run append pyarrow
    ;;
  update)
    psql_src -v pattern="${2:?pattern}" -v n="${3:?n}" <update.sql
    ;;
  reset)
    # Drop the destination table and the pipeline's state, keep the source.
    worker drop || true
    # dlt keeps its own state next to the tables (_dlt_pipeline_state) and
    # restores it when the local state is gone: remove the dataset's files.
    compose exec -T minio sh -c "mcli alias set m http://localhost:9000 minio-root-user minio-root-password >/dev/null && mcli rm -r --force m/warehouse/$BENCH/ >/dev/null" || true
    fresh_state
    ;;
  down)
    compose down -v >/dev/null 2>&1 || true
    docker volume ls -q | grep '^pg-merge-bench-state-' | xargs -r docker volume rm -f >/dev/null
    ;;
  *)
    sed -n '2,20p' "$0"; exit 2
    ;;
esac
