#!/usr/bin/env bash
# Vendor workspace-api's shared credential-binding fixture at one tag or
# commit: per case, the pipeline file workspace-api renders and the binding it
# puts on the credentials. tests/test_credential_binding_fixture.py checks that
# this worker reads each file back to the same source_config and computes the
# same destination. CI re-fetches at the pin in .workspace-api-version and
# fails on any difference from what is committed.
#
#   workspace/testdata/credential_binding/cases.json
#     -> tests/fixtures/credential_binding/cases.json
#
# Usage: scripts/vendor-binding-fixture.sh [<release tag>]   (the pin is a released tag)
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
repo="https://github.com/fairtier/workspace-api"
version="${1:-$(tr -d '[:space:]' < "$root/.workspace-api-version")}"

src="$(mktemp -d "${TMPDIR:-/tmp}/workspace-api-src.XXXXXX")"
trap 'rm -rf "$src"' EXIT

git -C "$src" init --quiet
git -C "$src" remote add origin "$repo"
git -C "$src" fetch --quiet --depth 1 origin "$version"
git -C "$src" checkout --quiet FETCH_HEAD -- workspace/testdata/credential_binding/cases.json

mkdir -p "$root/tests/fixtures/credential_binding"
cp "$src/workspace/testdata/credential_binding/cases.json" \
  "$root/tests/fixtures/credential_binding/cases.json"
echo "vendored the credential-binding fixture from $repo at $version"
