"""Сверка оценок кандидатов с журналом точных запросов Claim Discovery."""

import asyncio
import json

from scripts.shadow_claim_evidence import RecordedClient, save
from shared.wormsoft_http import CapacityWait


class DiscoveryClient(RecordedClient):
    """На один кандидат. Хранит причину даже при общем коде ошибки анализатора."""

    def __init__(self, client, directory, route):
        super().__init__(client, directory, route)
        self.blocked = None
        self.attempted = False
        self.available = False
        self.cache_only = False
        self.expanded = False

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
        try:
            result = await super()._request(key, kwargs)
        except RuntimeError as exc:
            if str(exc) == 'unknown_previous_request_outcome':
                self._block('unknown_outcome', key)
            raise
        if getattr(result, 'finish_reason', None) == 'length':
            self.truncated_key = key
        return result

    async def chat(self, **kwargs):
        if self.blocked:
            raise RuntimeError('candidate_deferred')
        result = await super().chat(**kwargs)
        if getattr(result, 'finish_reason', None) != 'length':
            return result
        # Сохранённый ответ подтверждает завершение запроса. Для обрыва по
        # длине допускаем один отдельный запрос с увеличенным лимитом.
        limit = kwargs['max_tokens']
        if not self.expanded and limit < 8192:
            self.expanded = True
            self.cache_only = False
            result = await super().chat(**{**kwargs, 'max_tokens': min(8192, 2 * limit)})
        if getattr(result, 'finish_reason', None) == 'length':
            self._block('truncated', self.truncated_key)
            raise RuntimeError('claim_output_truncated')
        return result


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
