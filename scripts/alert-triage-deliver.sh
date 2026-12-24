#!/usr/bin/env bash
# Save final snapshot atomically; notification intent prevents duplicate delivery.
# $1 digest, $2 send|skip|reconcile, $3 explicit Europe/Moscow slot (recommended).
set -euo pipefail
REPO="${REPO:-/opt/frontier-intelligence}"
args=(--repo "$REPO" --input "${1:?digest path required}" --mode "${2:-send}")
if [ -n "${3:-}" ]; then args+=(--slot "$3"); fi
exec python3 "$REPO/scripts/alert_triage_daily.py" "${args[@]}"
