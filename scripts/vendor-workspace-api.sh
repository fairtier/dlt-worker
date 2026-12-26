#!/usr/bin/env bash
# Vendor what this worker shares with workspace-api, at one release tag:
#
#   workspace/testdata/credential_binding/cases.json
#     -> tests/fixtures/credential_binding/cases.json
#        per case, the pipeline file workspace-api renders and the binding it
#        puts on the credentials; tests/test_credential_binding_fixture.py
#        checks that this worker reads each file back to the same
#        source_config and computes the same destination.
#   schemas/pipeline.schema.json
#     -> src/dlt_worker/schemas/workspace_pipeline.schema.json
#        the published pipeline file schema; source_config_check.py checks
#        every non-rest_api source_config against its source type's part.
#
# CI re-fetches at the pin in .workspace-api-version and fails on any
# difference from what is committed.
#
# Usage: scripts/vendor-workspace-api.sh [<release tag>]   (the pin is a released tag)
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
repo="https://github.com/fairtier/workspace-api"
version="${1:-$(tr -d '[:space:]' < "$root/.workspace-api-version")}"

src="$(mktemp -d "${TMPDIR:-/tmp}/workspace-api-src.XXXXXX")"
trap 'rm -rf "$src"' EXIT

git -C "$src" init --quiet
git -C "$src" remote add origin "$repo"
git -C "$src" fetch --quiet --depth 1 origin "$version"
git -C "$src" checkout --quiet FETCH_HEAD -- \
  workspace/testdata/credential_binding/cases.json schemas/pipeline.schema.json

mkdir -p "$root/tests/fixtures/credential_binding" "$root/src/dlt_worker/schemas"
cp "$src/workspace/testdata/credential_binding/cases.json" \
  "$root/tests/fixtures/credential_binding/cases.json"
cp "$src/schemas/pipeline.schema.json" \
  "$root/src/dlt_worker/schemas/workspace_pipeline.schema.json"
echo "vendored the credential-binding fixture and the pipeline schema from $repo at $version"
