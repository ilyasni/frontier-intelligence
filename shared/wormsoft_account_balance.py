"""Fresh provider balance, distinct from local estimated usage.

No positive cache or retry: each admission checks the provider. An unavailable
account endpoint must not turn an incomplete local ledger into zero spend.
"""
from __future__ import annotations

import math
import asyncio
import weakref
import time
from urllib.parse import urlsplit

import httpx

from shared.wormsoft_http import http_slot


def validate_account_balance(data, profile, *, now: float) -> dict:
    if not isinstance(data, dict) or data.get('isFrozen') is not False:
        raise ValueError('wormsoft account unavailable or frozen')
    if data.get('subscriptionType') != profile.plan_id:
        raise ValueError('wormsoft account plan mismatch')
    fields = ('subscriptionLimit', 'subscriptionLimitResetAt', 'boostLimit',
              'boostLimitResetAt', 'totalLimit')
    for key in fields:
        value = data.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
            raise ValueError('invalid wormsoft account balance')
    if data['subscriptionLimit'] > profile.credit_limit:
        raise ValueError('wormsoft remaining exceeds selected plan')
    if not math.isclose(data['totalLimit'], data['subscriptionLimit'] + data['boostLimit'], rel_tol=1e-9, abs_tol=1e-6):
        raise ValueError('inconsistent wormsoft account balance')
    reset = data['subscriptionLimitResetAt']
    # Zero is explicitly documented: lazy reset on the next debit.
    if reset and reset <= now:
        raise ValueError('expired wormsoft account balance')
    return {key: data[key] for key in ('subscriptionType', 'isFrozen', *fields)}


async def _fetch_account_balance(settings, profile) -> dict:
    url = urlsplit(settings.wormsoft_api_base)
    if url.scheme != 'https' or not url.hostname or url.username or url.password:
        raise ValueError('invalid wormsoft account origin')
    from shared.redis_client import get_client
    async with (
        http_slot(get_client(), profile, lease_seconds=30, wait_seconds=15),
        httpx.AsyncClient(timeout=5.0, follow_redirects=False) as client,
    ):
        started = time.time()
        response = await client.get(
            f'{url.scheme}://{url.netloc}/api/v1/account/limits',
            headers={'Authorization': f'Bearer {settings.wormsoft_api_key}'},
        )
        response.raise_for_status()
        data = validate_account_balance(response.json(), profile, now=time.time())
    data['request_started_at'] = started
    data['observed_at'] = time.time()
    return data


# Coalesce concurrent readers within one event loop. No completed response cache.
_inflight = weakref.WeakKeyDictionary()


async def fetch_account_balance(settings, profile) -> dict:
    loop = asyncio.get_running_loop()
    tasks = _inflight.setdefault(loop, {})
    # Credential is used only as an in-memory identity; never logged or persisted.
    key = (settings.wormsoft_api_base, settings.wormsoft_api_key, profile.plan_id, profile.credit_limit)
    task = tasks.get(key)
    if task is None or task.done():
        task = loop.create_task(_fetch_account_balance(settings, profile))
        tasks[key] = task
        def finished(done):
            if tasks.get(key) is done:
                tasks.pop(key, None)
            if not done.cancelled():
                done.exception()  # consume if every waiter was cancelled
        task.add_done_callback(finished)
    return await asyncio.shield(task)
