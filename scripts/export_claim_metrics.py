"""Атомарный экспорт только отчёта текущего запуска. Выполняется на хосте."""

import json
from pathlib import Path
import sys
import tempfile

if __package__:
    from .claim_length_recovery import read_recovery
else:
    from claim_length_recovery import read_recovery


def export(latest_path: Path, output: Path, token: str):
    if not token:
        return False
    for path in (latest_path, latest_path.with_name('latest-attempt.json')):
        if not path.is_file():
            continue
        latest = json.loads(path.read_bytes())
        if latest.get('metrics_run_id') == token and latest.get('apply') is True:
            break
    else:
        return False
    requests = latest_path.parent / 'requests'
    states = dict(waiting=0, completed=0, recovered=0, unresolved=0)
    for path in (requests / 'retry_once').glob('*.json'):
        receipt = json.loads(path.read_bytes())
        state = receipt.get('state') if receipt.get('key') == path.stem else None
        if state in ('authorized_once', 'capacity_deferred'):
            states['waiting'] += 1
        elif state == 'complete' and receipt.get('response', {}).get('finish_reason') == 'stop':
            states['completed'] += 1
        elif state == 'complete' and read_recovery(requests, path.stem):
            states['recovered'] += 1
        else:
            states['unresolved'] += 1
    gauges = dict(blocked_requests=latest['blocked_requests'],
                  blocked_candidates=latest['blocked_candidates'],
                  deferred_candidates=latest['deferred'], analysis_errors=latest['errors'],
                  attempt_incomplete=int(latest.get('attempt_incomplete', False)))
    output.mkdir(parents=True, exist_ok=True)
    prefix = 'frontier_claim_discovery_'
    with tempfile.NamedTemporaryFile(mode='w', dir=output, delete=False) as f:
        for name, value in gauges.items():
            f.write(f'# TYPE {prefix}{name} gauge\n{prefix}{name} {int(value)}\n')
        f.write(f'# TYPE {prefix}retry_once gauge\n')
        for state, count in states.items():
            f.write(f'{prefix}retry_once{{state="{state}"}} {count}\n')
    temp = Path(f.name)
    temp.chmod(0o644)
    temp.replace(output / 'frontier_claim_discovery.prom')
    return True


if __name__ == '__main__':
    if not export(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]):
        sys.exit('Нет снимка текущего запуска Claim Discovery. Сохранены предыдущие метрики.')
