import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests import test_wormsoft_credit_ledger
from tests.test_wormsoft_credit_ledger import _now
from tests import test_wormsoft_runtime_profile
from tests.test_wormsoft_runtime_profile import select
from shared import wormsoft_credit_ledger as ledger
from worker.provider_budget_manager import ProviderBudgetManager
from worker.wormsoft_credit_guard import WormsoftCreditGuard


redis = test_wormsoft_credit_ledger.redis
runtime = test_wormsoft_runtime_profile.runtime


@pytest.mark.asyncio
async def test_fresh_account_balance_allows_despite_old_unknown(redis, runtime, monkeypatch):
    import worker.wormsoft_credit_guard as mod
    await select(redis, 500000, 18000)
    marker = await ledger.begin_credit_request(redis)
    await redis.zadd(ledger.PENDING_KEY, {marker: await _now(redis) - 181})
    monkeypatch.setattr(mod, 'fetch_account_balance', AsyncMock(return_value={'subscriptionLimit': 493444}), raising=False)
    guard = WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime)
    assert await guard.allow(provider='wormsoft', execution_role='primary') == (True, 'ok')


@pytest.mark.asyncio
async def test_account_failure_does_not_fall_back_to_zero_local_spend(redis, runtime, monkeypatch):
    import worker.wormsoft_credit_guard as mod
    await select(redis, 500000, 18000)
    monkeypatch.setattr(mod, 'fetch_account_balance', AsyncMock(side_effect=RuntimeError('unavailable')), raising=False)
    guard = WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime)
    assert await guard.allow(provider='wormsoft', execution_role='primary') == (False, 'wormsoft_account_limits_unavailable')


@pytest.mark.asyncio
async def test_terminal_unknown_leaves_audit_not_zero_cost(redis):
    await redis.hset(ledger.HISTORY_KEY, mapping={'known_since': await _now(redis) - 86400, 'last_event_at': 0})
    marker = await ledger.begin_credit_request(redis)
    close = getattr(ledger, 'close_unknown_request', None)
    assert callable(close), 'terminal request needs a durable UNKNOWN transition'
    assert await close(redis, marker, 'http_500')
    assert not await close(redis, marker, 'http_500')
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    assert await redis.zcard(ledger.EVENTS_KEY) == 0
    history = await ledger.credit_history(redis, window_seconds=18000)
    assert not history['complete']
    assert history['unknown_count'] == 1

@pytest.mark.asyncio
@pytest.mark.parametrize('outcome', ['http_500', 'cancel', 'missing_usage', 'success'])
async def test_physical_attempt_terminates_before_content_validation(redis, runtime, outcome):
    from shared.wormsoft_plan import load_wormsoft_estimator
    from worker.wormsoft_accounting import WormsoftAccounting
    from worker.wormsoft_client import WormsoftTextClient
    response = SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=10), choices=[])
    if outcome == 'missing_usage':
        response.usage = None
    error = RuntimeError('test upstream')
    error.status_code = 500
    create = AsyncMock(return_value=SimpleNamespace(parse=lambda: response))
    if outcome == 'http_500':
        create.side_effect = error
    elif outcome == 'cancel':
        create.side_effect = asyncio.CancelledError()
    client = object.__new__(WormsoftTextClient)
    client._client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(with_raw_response=SimpleNamespace(create=create))))
    client._guard = SimpleNamespace(record_success=AsyncMock(side_effect=RuntimeError('metrics down')))
    accounting = WormsoftAccounting(redis, await load_wormsoft_estimator(redis), 'wormsoft/agent/medium')
    if outcome in {'http_500', 'cancel'}:
        with pytest.raises((RuntimeError, asyncio.CancelledError)):
            await client._create_accounted(accounting, model='test')
    else:
        assert await client._create_accounted(accounting, model='test') is response
    assert create.await_count == 1
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    assert await redis.zcard(ledger.UNKNOWN_KEY) == (0 if outcome == 'success' else 1)
    assert await ledger.credit_usage(redis, window_seconds=18000) == (13 if outcome == 'success' else 0)


@pytest.mark.parametrize('update', [{'isFrozen': True}, {'subscriptionLimit': True}, {'totalLimit': float('nan')}, {'subscriptionType': 'other'}, {'totalLimit': 7}, {'subscriptionLimitResetAt': 1}])
def test_account_invalid_is_closed(update):
    from shared.wormsoft_account_balance import validate_account_balance
    payload = dict(subscriptionType='simple', subscriptionLimit=490000, subscriptionLimitResetAt=0, boostLimit=0, boostLimitResetAt=0, totalLimit=490000, isFrozen=False)
    payload.update(update)
    with pytest.raises(ValueError):
        validate_account_balance(payload, SimpleNamespace(plan_id='simple', credit_limit=500000), now=100)


def test_documented_lazy_reset_is_valid():
    from shared.wormsoft_account_balance import validate_account_balance
    payload = dict(subscriptionType='simple', subscriptionLimit=500000, subscriptionLimitResetAt=0, boostLimit=0, boostLimitResetAt=0, totalLimit=500000, isFrozen=False)
    assert validate_account_balance(payload, SimpleNamespace(plan_id='simple', credit_limit=500000), now=100)['subscriptionLimit'] == 500000

@pytest.mark.asyncio
async def test_unknown_response_cost_is_not_fake_zero(redis, runtime):
    from shared.wormsoft_plan import load_wormsoft_estimator
    from worker.wormsoft_accounting import WormsoftAccounting
    from worker.provider_adapters import WormsoftAdapter
    from worker.llm_types import GigaChatResponse
    estimator = await load_wormsoft_estimator(redis)
    account = WormsoftAccounting(redis, estimator, 'wormsoft/agent/medium')
    await account.begin()
    await account.settle(SimpleNamespace(usage=None))
    response = WormsoftAdapter._priced_response(GigaChatResponse(content='ok', model='test', provider='wormsoft'), 'wormsoft/agent/medium', estimator, account)
    assert response.wormsoft_credit_cost is None
    assert response.wormsoft_credit_components == {}

@pytest.mark.asyncio
async def test_cancel_during_begin_cleans_marker_without_dispatch(redis, runtime, monkeypatch):
    import worker.wormsoft_accounting as mod
    from shared.wormsoft_plan import load_wormsoft_estimator
    real = mod.begin_credit_request
    written, release = asyncio.Event(), asyncio.Event()
    async def delayed(*args, **kwargs):
        result = await real(*args, **kwargs)
        written.set()
        await release.wait()
        return result
    monkeypatch.setattr(mod, 'begin_credit_request', delayed)
    account = mod.WormsoftAccounting(redis, await load_wormsoft_estimator(redis), 'wormsoft/agent/medium')
    task = asyncio.create_task(account.begin())
    await written.wait()
    task.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError): await task
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    assert await redis.zcard(ledger.UNKNOWN_KEY) == 0


@pytest.mark.asyncio
async def test_balance_coalesces_concurrent_calls_without_completed_cache(monkeypatch):
    import shared.wormsoft_account_balance as mod
    calls = []
    async def fetch(*args):
        calls.append(1)
        await asyncio.sleep(.01)
        return {'subscriptionLimit': 500000}
    monkeypatch.setattr(mod, '_fetch_account_balance', fetch)
    settings = SimpleNamespace(wormsoft_api_base='https://example.test/api/gpt', wormsoft_api_key='test-only')
    profile = SimpleNamespace(plan_id='simple', credit_limit=500000)
    await asyncio.gather(*(mod.fetch_account_balance(settings, profile) for _ in range(10)))
    assert len(calls) == 1
    await mod.fetch_account_balance(settings, profile)
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_final_balance_is_after_pacing_and_before_marker():
    from worker.wormsoft_client import WormsoftTextClient
    steps = []
    def fn(name, result=None):
        async def f(*args, **kwargs):
            steps.append(name)
            return result
        return f
    client = object.__new__(WormsoftTextClient)
    client._acquire_request_slot = fn('semaphore')
    client._release_request_slot = lambda: steps.append('release')
    client._guard = SimpleNamespace(reserve_slot=fn('pacing', (True, 'ok')), record_success=fn('guard_success'))
    client._client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(with_raw_response=SimpleNamespace(create=fn('http', SimpleNamespace(parse=lambda: 'response'))))))
    accounting = SimpleNamespace(prepare=fn('balance'), begin=fn('marker'), settle=fn('settle'))
    assert await client._chat_once(system='s', user='u', model='m', max_tokens=1, accounting=accounting) == 'response'
    assert steps == ['semaphore', 'pacing', 'balance', 'marker', 'http', 'settle', 'guard_success', 'release']
