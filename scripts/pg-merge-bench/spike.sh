#!/usr/bin/env bash
# The merge-at-real-size spike: spike.py (in the dlt-worker image) and
# compact.py (in the iceberg-maintenance image) against run.sh's stack. See
# README.md here, "Spike: a two-phase merge".
#
#   spike.sh merge <spike.py merge args>     under the dlt chart's limits
#   spike.sh py <spike.py args>              anything else, no memory limit
#   spike.sh compact <namespace.table>       iceberg-maintenance's compaction
#
# IMAGE, MAINTENANCE_IMAGE, MEMORY, CPUS and CPUSET override the defaults;
# CPUSET_ORACLE (default 2-5) is where the unlimited commands run, and
# COMPACT_ENV adds -e options to the compaction.
# Results go to stdout and, for the lines that carry them, to results.log.
set -euo pipefail

IMAGE=${IMAGE:-ghcr.io/fairtier/dlt-worker:0.25.1}
MAINTENANCE_IMAGE=${MAINTENANCE_IMAGE:-ghcr.io/fairtier/iceberg-maintenance:0.12.1}
MEMORY=${MEMORY:-640m}
CPUS=${CPUS:-1}
CPUSET=${CPUSET:-0,1}

cd "$(dirname "$0")"
NET=pg-merge-bench_default
WORKVOL=pg-merge-bench-spike-work
STORE=(-e AWS_ACCESS_KEY_ID=minio-root-user -e AWS_SECRET_ACCESS_KEY=minio-root-password
  -e AWS_ENDPOINT_URL=http://minio:9000 -e AWS_REGION=local-01)

workvol() {
  docker volume inspect "$WORKVOL" >/dev/null 2>&1 && return
  docker volume create "$WORKVOL" >/dev/null
  docker run --rm --user 0 -v "$WORKVOL:/w" --entrypoint chown "$IMAGE" 1000:1000 /w
}

# Oracle and set-up commands: no memory limit, and off the CPUs the merge
# runs on.
spike() {
  workvol
  docker run --rm --network "$NET" --cpuset-cpus "${CPUSET_ORACLE:-2-5}" \
    -v "$PWD:/bench:ro" -v "$WORKVOL:/work" "${STORE[@]}" \
    --entrypoint python "$IMAGE" /bench/spike.py "$@"
}

log() { tee >(grep --line-buffered -E '^(SPIKE|VERIFY|COMPACT|CHECKSUM|CHANGES|DELETE|INSPECT) ' >>results.log); }

case ${1:-} in
  merge)
    shift
    workvol
    docker run --rm --name pg-merge-bench-spike-merge --network "$NET" \
      --memory "$MEMORY" --memory-swap "$MEMORY" --cpus "$CPUS" --cpuset-cpus "$CPUSET" -e SPIKE_TRACE="${SPIKE_TRACE:-}" \
      -v "$PWD:/bench:ro" -v "$WORKVOL:/work" "${STORE[@]}" \
      --entrypoint python "$IMAGE" /bench/spike.py merge "$@" 2>&1 | log
    ;;
  py)
    shift
    spike "$@" 2>&1 | log
    ;;
  compact)
    # The job's gates, tuned so that the bench's ~9 MB files count as small:
    # what a box's nightly run does to a table of many small appends.
    docker run --rm --network "$NET" --memory 1g --memory-swap 1g --cpuset-cpus "$CPUSET" \
      -v "$PWD:/bench:ro" "${STORE[@]}" \
      -e CATALOG_URI=http://lakekeeper:8181/catalog -e WAREHOUSE=demo \
      -e OIDC_CLIENT_ID=unused -e OIDC_CLIENT_SECRET=unused -e OIDC_TOKEN_URL=http://unused.invalid \
      -e SMALL_FILE_MAX_BYTES=$((64 * 1024 * 1024)) -e MIN_INPUT_FILES=2 \
      -e REWRITE_MIN_SMALL_FRACTION=0 -e OTEL_SDK_DISABLED=true \
      ${COMPACT_ENV:-} \
      --entrypoint python "$MAINTENANCE_IMAGE" /bench/compact.py "${2:?table}" 2>&1 | log
    ;;
  *)
    sed -n '2,14p' "$0"; exit 2
    ;;
esac
