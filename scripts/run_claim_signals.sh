#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/compose-profiles.sh
export COMPOSE_PROFILES="$FRONTIER_PROFILES_FULL"
frontier_assert_profiles
claim_state=/var/lib/frontier-claim-signals
install -d -m 700 "$claim_state"
status=0
docker compose run --rm --no-deps -T \
  -e PYTHONDONTWRITEBYTECODE=1 -e OPENBLAS_NUM_THREADS=1 \
  -v "$PWD:/app:ro" -v "$claim_state:/claim-state" \
  --entrypoint python admin scripts/refresh_claim_signals.py \
  --state-dir /claim-state --workspaces design auto_hmi ai_trends "$@" || status=$?

# Метрики без ID и содержимого доступны node-exporter. Ошибки процесса
# по-прежнему видны через systemd, lifecycle не меняет снимок discovery.
if [[ " $* " == *" --apply "* && " $* " != *" --lifecycle-only "* && ( $status == 0 || $status == 2 ) ]]; then
  python3 - "$claim_state/latest.json" "$PWD/prometheus/textfile" <<'PY'
import json
import sys
import tempfile
from pathlib import Path

latest = json.loads(Path(sys.argv[1]).read_bytes())
states = dict(waiting=0, completed=0, unresolved=0)
for path in (Path(sys.argv[1]).parent / 'requests' / 'retry_once').glob('*.json'):
    receipt = json.loads(path.read_bytes())
    state = receipt.get('state') if receipt.get('key') == path.stem else None
    if state in ('authorized_once', 'capacity_deferred'):
        states['waiting'] += 1
    elif state == 'complete' and receipt.get('response', {}).get('finish_reason') == 'stop':
        states['completed'] += 1
    else:
        states['unresolved'] += 1
output = Path(sys.argv[2])
output.mkdir(parents=True, exist_ok=True)
with tempfile.NamedTemporaryFile(mode='w', dir=output, delete=False) as f:
    f.write('# TYPE frontier_claim_discovery_blocked_requests gauge\n')
    f.write(f"frontier_claim_discovery_blocked_requests {int(latest['blocked_requests'])}\n")
    f.write('# TYPE frontier_claim_discovery_blocked_candidates gauge\n')
    f.write(f"frontier_claim_discovery_blocked_candidates {int(latest['blocked_candidates'])}\n")
    f.write('# TYPE frontier_claim_discovery_deferred_candidates gauge\n')
    f.write(f"frontier_claim_discovery_deferred_candidates {int(latest['deferred'])}\n")
    f.write('# TYPE frontier_claim_discovery_retry_once gauge\n')
    for state, count in states.items():
        f.write(f'frontier_claim_discovery_retry_once{{state="{state}"}} {count}\n')
temp = Path(f.name)
temp.chmod(0o644)
temp.replace(output / 'frontier_claim_discovery.prom')
PY
fi
exit "$status"
