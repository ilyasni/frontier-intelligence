#!/usr/bin/env bash
set -euo pipefail

cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1

docker compose \
  exec -T worker \
  python /app/scripts/qdrant_backfill_versioned.py "$@"
