"""Durable daily snapshots. Uses only stdlib; no LLM and no notification sender."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
import subprocess
from pathlib import Path
import tempfile
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler
from zoneinfo import ZoneInfo

START = '<!-- frontier-reconcile:start -->'
END = '<!-- frontier-reconcile:end -->'


def atomic_write(path, text):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix='.' + path.name)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


@contextmanager
def slot_lock(directory, slot):
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / (slot + '.lock')).open('a') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        yield


DIGEST_RULES = {
    "FrontierWormsoftFallbackBurst": "Переключения Wormsoft",
    "FrontierOpenRouterTextFallbackBurst": "Переключения OpenRouter Text",
    "FrontierOpenRouterVisionFallbackBurst": "Переключения OpenRouter Vision",
    "FrontierSourceDatelessRatioJumped": "Источники без дат",
}


def read_snapshot():
    with build_opener(ProxyHandler({})).open('http://127.0.0.1:9090/api/v1/alerts', timeout=15) as response:
        data = json.load(response)
    if data.get('status') != 'success' or not isinstance(data.get('data', {}).get('alerts'), list):
        raise ValueError('invalid Prometheus snapshot')
    expression = (
        'max by (alertname, workspace, source_id, task, reason, to_provider) '
        '(max_over_time(ALERTS{alertstate="firing",severity="warning",alertname=~"'
        + '|'.join(DIGEST_RULES) + '"}[24h]))'
    )
    url = 'http://127.0.0.1:9090/api/v1/query?' + urlencode({'query': expression})
    with build_opener(ProxyHandler({})).open(url, timeout=15) as response:
        history = json.load(response)
    if history.get('status') != 'success' or history['data']['resultType'] != 'vector':
        raise ValueError('invalid Prometheus daily history')
    series = [row['metric'] for row in history['data']['result']]
    return dict(observed_at=datetime.now(timezone.utc).isoformat(), alerts=data['data']['alerts'], diagnostics=series)


def diagnostic_lines(snapshot):
    lines = []
    for name, title in DIGEST_RULES.items():
        objects = sorted({
            ' / '.join(str(series[key]) for key in ('workspace', 'source_id', 'task', 'to_provider', 'reason') if series.get(key))
            for series in snapshot.get('diagnostics', []) if series.get('alertname') == name
        })
        if objects:
            lines.append(title + (': ' + ', '.join(filter(None, objects)) if any(objects) else ''))
    return lines


def render(snapshot):
    alerts = [a for a in snapshot['alerts'] if a.get('state') == 'firing']
    lines = [START, '## Последняя сохранённая сверка', '',
             'Observed-at UTC: ' + snapshot['observed_at'], '',
             'Этот снимок заменяет текущие статусы в раннем разборе выше; исторические события сохраняются.', '',
             '| Alert | Severity | Active since | Value |', '|---|---|---|---|']
    def cell(value):
        return str(value).replace('|', '\\|').replace('\n', ' ')
    for alert in sorted(alerts, key=lambda a: a.get('labels', {}).get('alertname', '')):
        labels = alert.get('labels', {})
        lines.append('| ' + ' | '.join(cell(v) for v in [labels.get('alertname', '?'), labels.get('severity', '?'), alert.get('activeAt', '?'), alert.get('value', '?')]) + ' |')
    if not alerts:
        lines.append('| Нет firing alerts | — | — | — |')
    history = diagnostic_lines(snapshot)
    if history:
        lines.extend(['', '### Диагностика за последние 24 часа', '', *['- ' + line for line in history]])
    lines.extend(['', 'Полные labels и значения сохранены в соседнем `.snapshot.json`.', END])
    return '\n'.join(lines) + '\n'


def persist(directory, slot, mode, body=None, snapshot=None):
    # Caller holds slot lock across persistence AND delivery intent/receipt.
    datetime.strptime(slot, '%Y-%m-%d')
    path = directory / (slot + '.md')
    receipt_path = directory / (slot + '.receipt.json')
    receipt = json.loads(receipt_path.read_text()) if receipt_path.exists() else {}
    if mode == 'baseline' and path.exists():
        return receipt
    snapshot = snapshot or read_snapshot()  # Failure is visible, never an empty all-clear.
    previous = path.read_text(encoding='utf-8') if path.exists() else ''
    if mode == 'reconcile':
        body = previous + ('\n\n## Дополнение к разбору\n\n' + body if body else '')
    elif mode == 'baseline':
        body = '# Frontier daily ' + slot + '\n\nСтатус: предварительный серверный снимок. Разбор DSH ещё не сохранён; доставка не выполнялась.\n'
    body = body or previous
    if not body:
        raise ValueError('digest is empty')
    while START in body:
        begin = body.index(START)
        end = body.find(END, begin)
        if end < 0:
            raise ValueError('incomplete reconcile section')
        body = body[:begin] + body[end + len(END):]
    text = body.rstrip() + '\n\n' + render(snapshot)
    receipt.update(slot=slot, observed_at=snapshot['observed_at'], digest_sha256=hashlib.sha256(text.encode()).hexdigest())
    receipt.setdefault('delivery', 'legacy_unknown' if previous else 'not_attempted')
    if mode == 'baseline':
        receipt['report'] = 'provisional'
    else:
        receipt['report'] = 'reconciled' if mode == 'reconcile' else 'prepared'
    # Never erase sent/unknown delivery history when saving a later reconcile.
    atomic_write(receipt_path, json.dumps(receipt, ensure_ascii=False, indent=2))
    atomic_write(directory / (slot + '.snapshot.json'), json.dumps(snapshot, ensure_ascii=False, indent=2))
    atomic_write(path, text)
    return receipt


def deliver(directory, slot, mode, body, *, repo):
    with slot_lock(directory, slot):
        receipt_path = directory / (slot + '.receipt.json')
        old = json.loads(receipt_path.read_text()) if receipt_path.exists() else {}
        if not body or not body.strip():
            raise ValueError('nonempty narrative required')
        if mode != 'reconcile':
            if old.get('delivery') in {'sent', 'skipped', 'unknown', 'legacy_unknown'}:
                raise RuntimeError('delivery already completed or unknown; use reconcile, never replay')
            if not old and (directory / (slot + '.md')).exists():
                raise RuntimeError('legacy delivery unknown; use reconcile')
            if not body or not body.strip():
                raise ValueError('nonempty final narrative required')
        try:
            snapshot = read_snapshot()
        except Exception:
            if body and body.strip():
                atomic_write(directory / (slot + '.candidate.md'), body)
                atomic_write(directory / (slot + '.error.json'), json.dumps({'status': 'snapshot_unavailable', 'observed_at': datetime.now(timezone.utc).isoformat()}))
            raise
        receipt = persist(directory, slot, mode, body, snapshot)
        if mode == 'reconcile':
            print('deliver: reconcile saved; no delivery')
            return
        firing = any(a.get('state') == 'firing' and a.get('labels', {}).get('severity') in {'critical', 'warning'} for a in snapshot['alerts'])
        if mode == 'skip' and firing:
            raise RuntimeError('new firing warning/critical: digest saved; choose send after review')
        if mode == 'skip' or not (firing or snapshot.get('diagnostics')):
            receipt['delivery'] = 'skipped'
            receipt['report'] = 'final'
            atomic_write(receipt_path, json.dumps(receipt, ensure_ascii=False, indent=2))
            print('deliver: ntfy skipped; final snapshot has no firing critical/warning')
            return
        # Persist intent before touching sender; a crash/timeout cannot cause replay.
        code = "import sys,asyncio; from admin.backend.services.ntfy_alerts import send_ntfy_alert_message as s, truncate_ntfy_message as t; print('FRONTIER_NTFY_SENT' if asyncio.run(s(t(sys.stdin.read(), suffix=sys.argv[1]), title='Frontier · разбор за день', priority='low')) else 'FRONTIER_NTFY_DISABLED')"
        suffix = '\n\nFull report: docs/ops/alert-digests/' + slot + '.md on server'
        tasks = {}
        for alert in snapshot['alerts']:
            labels = alert.get('labels', {})
            if alert.get('state') != 'firing' or labels.get('severity') not in {'critical', 'warning'} or labels.get('notify') == 'never':
                continue
            name = labels.get('alertname', 'Alert')
            annotations = alert.get('annotations', {})
            action = annotations.get('action') or 'Откройте правило в Prometheus на CT109 и проверьте затронутый сервис.'
            tasks.setdefault((labels.get('severity') != 'critical', name), action)
        todo = [f"• {name}: {action}" for (_, name), action in sorted(tasks.items())]
        message = '\n'.join([f'Frontier · {slot}', *todo, *diagnostic_lines(snapshot), '', (directory / (slot + '.md')).read_text(encoding='utf-8')])
        ids = subprocess.run(['docker', 'ps', '-q', '--filter', 'label=com.docker.compose.project=frontier-intelligence', '--filter', 'label=com.docker.compose.service=admin'], capture_output=True, text=True, check=True).stdout.split()
        if len(ids) != 1:
            raise RuntimeError('expected exactly one admin sender')
        receipt['delivery'] = 'unknown'
        receipt['attempted_at'] = datetime.now(timezone.utc).isoformat()
        receipt['delivery_digest_sha256'] = receipt['digest_sha256']
        atomic_write(receipt_path, json.dumps(receipt, ensure_ascii=False, indent=2))
        result = subprocess.run(['docker', 'exec', '-i', ids[0], 'python', '-c', code, suffix], input=message, text=True, capture_output=True, timeout=90)
        lines = result.stdout.strip().splitlines()
        if result.returncode or not lines or lines[-1] != 'FRONTIER_NTFY_SENT':
            raise RuntimeError('ntfy delivery unconfirmed; reconcile only')
        receipt['delivery'] = 'sent'
        receipt['report'] = 'final'
        receipt['sent_at'] = datetime.now(timezone.utc).isoformat()
        atomic_write(receipt_path, json.dumps(receipt, ensure_ascii=False, indent=2))
        print('deliver: ntfy sent (via admin sender)')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--repo', default='/opt/frontier-intelligence')
    parser.add_argument('--slot', default=datetime.now(ZoneInfo('Europe/Moscow')).date().isoformat())
    parser.add_argument('--mode', choices=['baseline', 'reconcile', 'skip', 'send'], required=True)
    parser.add_argument('--input')
    args = parser.parse_args()
    # Validate before using slot in any pathname.
    if datetime.strptime(args.slot, '%Y-%m-%d').strftime('%Y-%m-%d') != args.slot:
        raise ValueError('slot must be YYYY-MM-DD')
    if args.mode != 'baseline' and args.slot != datetime.now(ZoneInfo('Europe/Moscow')).date().isoformat():
        raise ValueError('live modes require current Moscow slot; restore history separately from dated evidence')
    directory = Path(args.repo) / 'docs/ops/alert-digests'
    body = Path(args.input).read_text(encoding='utf-8-sig') if args.input else None
    if args.mode == 'baseline':
        with slot_lock(directory, args.slot):
            result = persist(directory, args.slot, args.mode)
        print(json.dumps(result, ensure_ascii=False))
    else:
        deliver(directory, args.slot, args.mode, body, repo=args.repo)


if __name__ == '__main__':
    main()
