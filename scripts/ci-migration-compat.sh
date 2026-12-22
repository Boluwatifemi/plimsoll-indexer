#!/usr/bin/env bash
# Check that this branch's migrations upgrade the schema production runs: build
# a database from the migrations at a base ref, fill every table, then apply
# the ones this branch adds. Needs no Docker; the tests start their own Postgres.
#
# Usage: scripts/ci-migration-compat.sh [base-ref]   (default: origin/main)
set -euo pipefail

cd "$(dirname "$0")/.."

BASE_REF="${1:-origin/main}"
BASE_SHA="$(git rev-parse --verify "${BASE_REF}^{commit}")"
MIGRATION_BASE_DIR="$(mktemp -d)"
export MIGRATION_BASE_DIR
trap 'rm -rf "$MIGRATION_BASE_DIR"' EXIT

git archive "$BASE_SHA" internal/store | tar -x -C "$MIGRATION_BASE_DIR" --strip-components=2

echo "==> Upgrading the schema of ${BASE_REF} (${BASE_SHA})"
go test -count=1 -v ./internal/store -run '^TestMigrationsUpgradeProduction$'
