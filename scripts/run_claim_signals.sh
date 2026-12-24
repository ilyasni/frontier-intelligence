#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/compose-profiles.sh
export COMPOSE_PROFILES="$FRONTIER_PROFILES_FULL"
frontier_assert_profiles
claim_state=/var/lib/frontier-claim-signals
install -d -m 700 "$claim_state"
docker compose run --rm --no-deps -T \
  -e PYTHONDONTWRITEBYTECODE=1 -e OPENBLAS_NUM_THREADS=1 \
  -v "$PWD:/app:ro" -v "$claim_state:/claim-state" \
  --entrypoint python admin scripts/refresh_claim_signals.py \
  --state-dir /claim-state --workspaces design auto_hmi ai_trends "$@"
