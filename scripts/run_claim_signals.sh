#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/compose-profiles.sh
export COMPOSE_PROFILES="$FRONTIER_PROFILES_FULL"
frontier_assert_profiles
claim_state=/var/lib/frontier-claim-signals
install -d -m 700 "$claim_state"
metrics_run_id="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
status=0
docker compose run --rm --no-deps -T \
  -e PYTHONDONTWRITEBYTECODE=1 -e OPENBLAS_NUM_THREADS=1 \
  -v "$PWD:/app:ro" -v "$claim_state:/claim-state" \
  --entrypoint python admin scripts/refresh_claim_signals.py \
  --metrics-run-id "$metrics_run_id" --state-dir /claim-state --workspaces design auto_hmi ai_trends "$@" || status=$?

# Код 1 может означать завершённый отчёт с ошибками анализа или падение
# до сохранения. Точный идентификатор не даст опубликовать старый снимок.
if [[ " $* " == *" --apply "* && " $* " != *" --lifecycle-only "* && $status -le 2 ]]; then
  python3 -B scripts/export_claim_metrics.py "$claim_state/latest.json" \
    "$PWD/prometheus/textfile" "$metrics_run_id" || {
    if [[ $status == 0 || $status == 2 ]]; then status=1; fi
  }
fi
exit "$status"
