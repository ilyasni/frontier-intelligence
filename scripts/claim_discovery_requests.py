"""Сверка оценок кандидатов с журналом точных запросов Claim Discovery."""

import asyncio
import json
from types import SimpleNamespace

from scripts.shadow_claim_evidence import RecordedClient, digest, save
from shared.wormsoft_http import CapacityWait
from worker.services.claim_evidence import EXTRACT, MAX_BATCH_DOCUMENTS
from worker.services.design_practice import _strict_json_object


class DiscoveryClient(RecordedClient):
    """На один кандидат. Хранит причину даже при общем коде ошибки анализатора."""

    def __init__(self, client, directory, route):
        super().__init__(client, directory, route)
        self.blocked = None
        self.attempted = False
        self.available = False
        self.cache_only = False
        self.expanded = False
        self.authorized_keys = set()

    def _block(self, reason, key):
        self.blocked = {'reason': reason, 'request_key': key}

    async def _send(self, path, key, kwargs):
        if self.cache_only:
            self._block('missing_receipt', key)
            raise RuntimeError('missing_receipt')
        if not self.available:
            self._block('batch_limit', key)
            raise RuntimeError('batch_limit')
        self.attempted = True
        try:
            return await super()._send(path, key, kwargs)
        except CapacityWait:
            self._block('capacity', key)
            raise
        except (Exception, asyncio.CancelledError):
            self._block('unknown_outcome', key)
            raise

    async def _request(self, key, kwargs):
        original = self.directory / f'{key}.json'
        once = self.directory / 'retry_once' / original.name
        path = original
        authorized = False
        if once.exists():
            # Под общим refresh.lock. Исходный журнал неизменяем, разрешение
            # расходуется записью inflight до первого await отправки.
            receipt = json.loads(once.read_text(encoding='utf-8'))
            if (receipt.get('key') != key or not original.exists() or
                    json.loads(original.read_text(encoding='utf-8')) != {'key': key, 'state': 'inflight'}):
                raise ValueError('retry_binding_mismatch')
            authorized = receipt == {'key': key, 'state': 'authorized_once'}
            path = once
            self.authorized_keys.add(key)
            self.cache_only = False
        try:
            if authorized:
                result = await self._send(path, key, kwargs)
            else:
                result = await self._request_at(path, key, kwargs)
        except RuntimeError as exc:
            if str(exc) == 'unknown_previous_request_outcome':
                self._block('unknown_outcome', key)
            raise
        if getattr(result, 'finish_reason', None) == 'length':
            self.truncated_key = key
        return result

    def _truncated(self):
        self._block('truncated', self.truncated_key)
        raise RuntimeError('claim_output_truncated')

    async def _split_extraction(self, kwargs, payload):
        docs = payload['documents']
        mid = len(docs) // 2
        observations = []
        for half in (docs[:mid], docs[mid:]):
            user = json.dumps({**payload, 'documents': half}, ensure_ascii=False, sort_keys=True)
            part = await super().chat(**{**kwargs, 'user': user})
            if part.finish_reason == 'length':
                self._truncated()
            if part.finish_reason != 'stop':
                raise ValueError('incomplete_model_response')
            items = _strict_json_object(part.content)['observations']
            ids = {doc['id'] for doc in half}
            if not isinstance(items, list) or any(
                not isinstance(item, dict) or item.get('doc_id') not in ids for item in items
            ):
                raise ValueError('invalid_extraction_schema')
            observations.extend(items)
        return SimpleNamespace(finish_reason='stop', content=json.dumps({'observations': observations}))

    async def chat(self, **kwargs):
        if self.blocked:
            raise RuntimeError('candidate_deferred')
        result = await super().chat(**kwargs)
        if getattr(result, 'finish_reason', None) != 'length':
            return result
        if self.truncated_key in self.authorized_keys:
            self._truncated()
        # Для обрыва по длине используем завершённый ответ увеличенной
        # версии, если он уже есть. Новая попытка только на одном этапе.
        limit = kwargs['max_tokens']
        if limit >= 8192:
            self._truncated()
        larger = {**kwargs, 'max_tokens': min(8192, 2 * limit)}
        key = digest({'route': self.route, 'request': larger})
        previous = (self.directory / f'{key}.json').exists()
        self.cache_only = False
        if previous:
            result = await super().chat(**larger)
            if result.finish_reason != 'length':
                return result
            if key in self.authorized_keys:
                self._truncated()
        if self.expanded:
            self._truncated()
        self.expanded = True
        if kwargs['system'] == EXTRACT:
            payload = json.loads(kwargs['user'])
            if 2 <= len(payload['documents']) <= MAX_BATCH_DOCUMENTS:
                return await self._split_extraction(kwargs, payload)
        if not previous:
            result = await super().chat(**larger)
            if result.finish_reason != 'length':
                return result
        self._truncated()


async def evaluate_candidate(path, binding, client, available, analyze):
    """Не используем неудачу как готовую оценку и не повторяем неизвестный вызов."""
    if path.exists():
        cached = json.loads(path.read_text(encoding='utf-8'))
        if cached['binding'] != binding:
            raise ValueError('evaluation_binding_mismatch')
        result = cached['result']
        if not result.get('errors') or not any(
            error.get('code') == 'incomplete_or_invalid_response' for error in result['errors']
        ):
            return result, None, False
        # Старые ошибки разбираем по журналу. Потеря журнала не даёт права
        # восстанавливать уже оплаченные ответы повторной генерацией.
        client.cache_only = True
    elif not available:
        return None, {'reason': 'batch_limit'}, False

    client.available = available
    result = await analyze(binding['documents'], client, workspace_id=binding['workspace_id'])
    if client.blocked:
        return None, client.blocked, client.attempted
    if not result.get('errors'):
        save(path, {'binding': binding, 'result': result})
    return result, None, client.attempted
