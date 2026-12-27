#!/usr/bin/env bash
# Build the workspace database schema the worker writes into, from
# workspace-api's own migrations at one release tag, for the DB tests
# (tests/test_workspace_db_postgres.py, `pytest -m db`).
#
# The worker never migrates (workspace-api owns the schema, workspace_db.py),
# so the tests take the schema from where a box takes it: the public repo's
# postgres/migrations/*.up.sql at the pin in .workspace-api-version, applied
# in order, each file as one transaction, stopping at the first error.
#
# Usage: scripts/apply-workspace-api-migrations.sh <database url> [<release tag>]
# The database should be empty. CI runs it against its postgres:17 service.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
repo="https://github.com/fairtier/workspace-api"
url="${1:?usage: $0 <database url> [<release tag>]}"
version="${2:-$(tr -d '[:space:]' < "$root/.workspace-api-version")}"

src="$(mktemp -d "${TMPDIR:-/tmp}/workspace-api-migrations.XXXXXX")"
trap 'rm -rf "$src"' EXIT

git -C "$src" init --quiet
git -C "$src" remote add origin "$repo"
git -C "$src" fetch --quiet --depth 1 origin "$version"
git -C "$src" checkout --quiet FETCH_HEAD -- postgres/migrations

shopt -s nullglob
files=("$src"/postgres/migrations/*.up.sql)
if [ "${#files[@]}" -eq 0 ]; then
  echo "no migrations in $repo at $version" >&2
  exit 1
fi
for f in "${files[@]}"; do
  PGOPTIONS="-c client_min_messages=warning" psql "$url" --quiet --no-psqlrc -v ON_ERROR_STOP=1 --single-transaction -f "$f" >/dev/null
done
echo "applied ${#files[@]} workspace-api migrations from $repo at $version"
