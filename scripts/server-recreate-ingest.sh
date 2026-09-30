#!/usr/bin/env bash
set -euo pipefail
cd /opt/frontier-intelligence
# Профили — единое определение в compose-profiles.sh (инлайновые --profile разъезжались).
. ./scripts/compose-profiles.sh
frontier_assert_profiles || exit 1
exec docker compose up -d --force-recreate xray ingest
