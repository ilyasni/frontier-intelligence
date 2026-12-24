import asyncio
import json
import time
from types import SimpleNamespace

import pytest

from tests import test_wormsoft_credit_ledger
from tests.test_wormsoft_credit_ledger import _now
from shared import wormsoft_credit_ledger as ledger
from shared import wormsoft_plan as plans
from shared.llm_control_plane import ExecutionReceipt
from worker.provider_budget_manager import ProviderBudgetManager
from worker.wormsoft_credit_guard import WormsoftCreditGuard
from worker.wormsoft_guard import WormsoftSharedGuard


redis = test_wormsoft_credit_ledger.redis


@pytest.fixture
async def runtime(redis, monkeypatch):
    monkeypatch.setattr(plans, 'PROFILE_KEY', ledger.EVENTS_KEY + ':plan')
    monkeypatch.setattr(plans, 'PRICING_KEY', ledger.EVENTS_KEY + ':pricing')
    now = await _now(redis)
    await redis.hset(ledger.HISTORY_KEY, mapping={'known_since': now - 86400, 'last_event_at': 0})
    await redis.set(plans.PRICING_KEY, json.dumps({'pricing': {'wormsoft/agent/medium': {'input': .03, 'output': 1, 'cache': .00005}}}))
    yield SimpleNamespace(wormsoft_runtime_profile_enabled=True, wormsoft_credit_soft_cap_ratio=.8, wormsoft_credit_hard_cap_ratio=.95)
    await redis.delete(plans.PROFILE_KEY, plans.PRICING_KEY)


async def select(redis, limit, seconds, rpm=60):
    profile = plans.WormsoftPlan(plan_id='simple', credit_limit=limit, window_seconds=seconds, requests_per_minute=rpm, price_rub=2000)
    await redis.set(plans.PROFILE_KEY, profile.model_dump_json())
    return profile


@pytest.mark.asyncio
async def test_running_guards_switch_limits_without_erasing_spend(redis, runtime, monkeypatch):
    async def balance(settings, profile):
        return {"subscriptionLimit": profile.credit_limit - 480000}
    monkeypatch.setattr("worker.wormsoft_credit_guard.fetch_account_balance", balance)
    guards = [WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime, service_name=s) for s in ['worker', 'admin', 'mcp']]
    await select(redis, 3000000, 14400)
    await ledger.credit_usage(redis, window_seconds=14400, credits=480000)
    for guard in guards:
        assert await guard.allow(provider='wormsoft', execution_role='primary') == (True, 'ok')
    profile = await select(redis, 500000, 18000)
    for guard in guards:
        assert await guard.allow(provider='wormsoft', execution_role='primary') == (False, 'wormsoft_credit_hard_cap')
    assert await ledger.credit_usage(redis, window_seconds=18000) == 480000
    for service in ['worker', 'admin', 'mcp']:
        assert json.loads(await redis.get('runtime:wormsoft:observed:' + service))['revision'] == profile.revision
    await select(redis, 3000000, 14400)
    assert await guards[0].allow(provider='wormsoft', execution_role='primary') == (True, 'ok')
    assert await ledger.credit_usage(redis, window_seconds=18000) == 480000


@pytest.mark.asyncio
async def test_incomplete_history_uses_account_and_receipt_keeps_pinned_cost(redis, runtime, monkeypatch):
    from unittest.mock import AsyncMock
    monkeypatch.setattr("worker.wormsoft_credit_guard.fetch_account_balance", AsyncMock(return_value={"subscriptionLimit": 500000}))
    await select(redis, 500000, 18000)
    now = await _now(redis)
    await redis.hset(ledger.HISTORY_KEY, mapping={'known_since': now - 14400})
    guard = WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime)
    assert await guard.allow(provider='wormsoft', execution_role='primary') == (True, 'ok')
    marker = await ledger.begin_credit_request(redis)
    receipt = ExecutionReceipt(task='relevance', task_family='text_generation', status='ok', actual_provider='wormsoft', requested_provider='wormsoft', actual_model='test', requested_model='wormsoft/agent/medium', cost_estimate=42.5, budget_attribution={'wormsoft_accounting_id': marker})
    await guard.record(receipt)
    assert await ledger.credit_usage(redis, window_seconds=18000) == 42.5


@pytest.mark.asyncio
async def test_shared_pacing_survives_hot_rpm_change(redis, runtime, monkeypatch):
    import worker.wormsoft_guard as module
    for name in ['QUARANTINE_KEY', 'LAST_START_KEY', 'FAILURE_BURST_KEY']:
        monkeypatch.setattr(module, name, ledger.EVENTS_KEY + ':' + name)
    await select(redis, 500000, 18000, rpm=600)
    guards = [WormsoftSharedGuard(redis=redis, settings=runtime, service_name=s) for s in ['worker', 'admin', 'mcp']]
    start = time.monotonic()
    assert all(ok for ok, _ in await asyncio.gather(*(g.reserve_slot() for g in guards)))
    assert time.monotonic() - start >= .18
    await select(redis, 500000, 18000, rpm=60)
    start = time.monotonic()
    assert await guards[0].reserve_slot() == (True, 'ok')
    assert time.monotonic() - start >= .85


@pytest.mark.asyncio
async def test_adapter_pins_price_and_marker_before_upstream(redis, runtime, monkeypatch):
    from unittest.mock import AsyncMock
    await select(redis, 500000, 18000)
    monkeypatch.setattr("shared.wormsoft_account_balance.fetch_account_balance", AsyncMock(return_value={"subscriptionLimit": 500000}))
    from dataclasses import replace
    from shared.llm_control_plane import ProviderExecutionRequest
    from worker.llm_types import GigaChatResponse, GigaChatUsage
    from worker.provider_adapters import WormsoftAdapter

    class Client:
        calls = 0
        async def chat(self, **kwargs):
            self.calls += 1
            assert await redis.zcard(ledger.PENDING_KEY) == 0
            await kwargs["accounting"].prepare()
            await kwargs["accounting"].begin()
            await kwargs["accounting"].settle(SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=10)))
            await redis.set(plans.PRICING_KEY, json.dumps({'pricing': {'wormsoft/agent/medium': {'input': 999, 'output': 999, 'cache': 999}}}))
            return GigaChatResponse(content='ok', model='actual', provider='wormsoft', usage=GigaChatUsage(prompt_tokens=100, completion_tokens=10))

    client = Client()
    adapter = WormsoftAdapter(service_name='worker', settings=runtime, redis=redis, text_client=client)
    request = ProviderExecutionRequest(system='s', user='u', task='relevance', task_family='text_generation', model='wormsoft/agent/medium')
    response = await adapter.execute(request)
    response = replace(response, fallback_reason='first provider unavailable')
    assert adapter.estimate_cost(response=response, requested_model=request.model, actual_model=response.model) == 13
    assert response.wormsoft_accounting_id
    await select(redis, 500000, 18000)
    guard = WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime)
    await guard.record(ExecutionReceipt(task='relevance', task_family='text_generation', status='ok', requested_provider='wormsoft', requested_model=request.model, actual_provider='wormsoft', actual_model='actual', cost_estimate=response.wormsoft_credit_cost, budget_attribution={'wormsoft_accounting_id': response.wormsoft_accounting_id, 'wormsoft_accounting_managed': response.wormsoft_accounting_managed}))
    assert await ledger.credit_usage(redis, window_seconds=18000) == 13
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    with pytest.raises(ValueError, match='pricing'):
        await adapter.execute(request.model_copy(update={'model': 'unknown'}))
    assert client.calls == 1


@pytest.mark.asyncio
async def test_finops_does_not_publish_remaining_for_incomplete_history(redis, runtime, monkeypatch):
    from admin.backend.services import llm_finops
    await select(redis, 500000, 18000)
    now = await _now(redis)
    await redis.hset(ledger.HISTORY_KEY, mapping={'known_since': now - 14400})
    monkeypatch.setattr(llm_finops, 'get_client', lambda: redis)
    monkeypatch.setattr(llm_finops, 'get_settings', lambda: runtime)
    snapshot = await llm_finops.fetch_llm_finops_snapshot()
    row = next(item for item in snapshot['reconciliations'] if item['provider'] == 'wormsoft')
    assert row['status'] == 'history_incomplete'
    assert row['published_remaining'] is None


@pytest.mark.asyncio
async def test_failed_record_keeps_pending_and_does_not_replay_response(redis, runtime, monkeypatch):
    await select(redis, 500000, 18000)
    marker = await ledger.begin_credit_request(redis)
    budget = ProviderBudgetManager(redis=redis, settings=runtime)
    async def broken(**kwargs):
        raise ConnectionError('temporary test failure')
    monkeypatch.setattr(budget, 'add_credit_usage', broken)
    guard = WormsoftCreditGuard(budget, settings=runtime)
    receipt = ExecutionReceipt(task='relevance', task_family='text_generation', status='ok', requested_provider='wormsoft', actual_provider='wormsoft', requested_model='test', actual_model='test', cost_estimate=13, budget_attribution={'wormsoft_accounting_id': marker})
    await guard.record(receipt)
    assert await redis.zscore(ledger.PENDING_KEY, marker) is not None
    await redis.zadd(ledger.PENDING_KEY, {marker: await _now(redis) - 181})
    assert not (await ledger.credit_history(redis, window_seconds=18000))['complete']
