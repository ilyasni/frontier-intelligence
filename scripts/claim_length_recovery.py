"""Проверка отдельно разрешённого восстановления без доступа к модели или секретам."""

import hashlib
import json
from pathlib import Path
import re


def _receipt(path: Path, key: str, finish: str):
    data = path.read_bytes()
    receipt = json.loads(data)
    if (receipt.get('key') != key or receipt.get('state') != 'complete'
            or receipt['response'].get('finish_reason') != finish):
        raise ValueError('recovery_receipt_mismatch')
    return hashlib.sha256(data).hexdigest(), receipt['response']


def _inspect(root, key, parts):
    if (not isinstance(parts, list) or not 1 <= len(parts) <= 2
            or not all(isinstance(k, str) and re.fullmatch('[a-f0-9]{64}', k) for k in [key, *parts])
            or len(set(parts)) != len(parts)):
        raise ValueError('invalid_recovery_keys')
    name = key + '.json'
    if json.loads((root / name).read_bytes()) != {'key': key, 'state': 'inflight'}:
        raise ValueError('recovery_original_mismatch')
    source, response = _receipt(root / 'retry_once' / name, key, 'length')
    if response.get('content'):
        raise ValueError('nonempty_recovery_source')
    # Общий журнал исключает повторную оплату за тот же фрагмент у другого кандидата.
    hashes, rows = zip(*(_receipt(root / (k + '.json'), k, 'stop') for k in parts))
    return {'source': source, 'parts': parts, 'hashes': list(hashes)}, rows


def seal_recovery(root, key, parts):
    """Фиксировать только после проверки всех частей под общим refresh.lock."""
    manifest, _ = _inspect(root, key, parts)
    path = root / 'length_recovery' / key / 'verified.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        if json.loads(path.read_bytes()) != manifest:
            raise ValueError('recovery_already_sealed')
        return
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(manifest), encoding='utf-8')
    temp.replace(path)


def read_recovery(root, key, expected=None):
    """Нет целой цепочки чеков — обрыв по-прежнему блокирует анализ."""
    path = root / 'length_recovery' / key / 'verified.json'
    if not path.is_file():
        return None
    try:
        manifest = json.loads(path.read_bytes())
        if expected is not None and manifest['parts'] != expected:
            return None
        actual, rows = _inspect(root, key, manifest['parts'])
    except (FileNotFoundError, ValueError, TypeError, KeyError, AttributeError):
        return None
    return rows if actual == manifest else None
