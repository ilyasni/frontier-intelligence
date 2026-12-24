"""Синтетический провайдер и отдельные процессы с настоящим Redis."""
import asyncio
import json
import sys
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from shared import wormsoft_credit_ledger as ledger
from shared import wormsoft_http as http
from shared import wormsoft_plan as plans
from tests import test_wormsoft_credit_ledger, test_wormsoft_runtime_profile
from tests.test_wormsoft_runtime_profile import select
from worker.wormsoft_accounting import WormsoftAccounting
from worker.wormsoft_client import WormsoftTextClient

redis = test_wormsoft_credit_ledger.redis
runtime = test_wormsoft_runtime_profile.runtime
MODEL = "wormsoft/agent/medium"
REQUEST = dict(model=MODEL, messages=[dict(role="user", content="Привет")], max_tokens=100)


@pytest.fixture
async def quota(redis, runtime, monkeypatch):
    prefix = ledger.PENDING_KEY
    for module, name in [(plans, "HTTP_LIMITS_KEY"), (http, "STARTS"), (http, "ACTIVE"), (http, "PAUSE")]:
        monkeypatch.setattr(module, name, prefix + ":" + name)
    await select(redis, 500000, 14400)
    await redis.set(plans.HTTP_LIMITS_KEY, json.dumps({"simple": dict(
        rate_limit_requests=120, rate_limit_seconds=60, concurrent_requests=5)}))
    try:
        yield prefix
    finally:
        await redis.delete(*[prefix + ":" + k for k in (
            "HTTP_LIMITS_KEY", "STARTS", "ACTIVE", "PAUSE", "holds:v1", "holds:v1:reconciled", "ready", "snapshot")])


def snapshot(left=25150, reset=None):
    now = time.time()
    return dict(subscriptionLimit=left, subscriptionLimitResetAt=now + 3600 if reset is None else reset,
                observed_at=now, request_started_at=now)


async def attempt(redis, balance, error=None, usage=True):
    account = WormsoftAccounting(redis, await plans.load_wormsoft_estimator(redis), MODEL,
                                 SimpleNamespace(wormsoft_runtime_profile_enabled=True))
    account.profile = await plans.load_wormsoft_plan(redis, account.settings)
    account.balance = balance
    response = SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=100) if usage else None)
    create = AsyncMock(return_value=SimpleNamespace(parse=lambda: response), side_effect=error)
    client = object.__new__(WormsoftTextClient)
    client._guard = SimpleNamespace(record_success=AsyncMock())
    client._client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
        with_raw_response=SimpleNamespace(create=create))))
    try:
        await client._create_accounted(account, **REQUEST)
    except http.CapacityWait:
        assert not create.await_count
        return "wait"
    assert create.await_count == 1
    return "sent"


_CHILD = """
import os
from redis.asyncio import from_url
import asyncio, json, sys
from tests.test_wormsoft_reservations import attempt, http, ledger, plans
async def run():
    redis = from_url(os.environ['WORMSOFT_LEDGER_TEST_REDIS_URL'], decode_responses=True)
    (ledger.PENDING_KEY, ledger.HISTORY_KEY, ledger.EVENTS_KEY, ledger.UNKNOWN_KEY,
     plans.PROFILE_KEY, plans.PRICING_KEY, plans.HTTP_LIMITS_KEY,
     http.STARTS, http.ACTIVE, http.PAUSE) = sys.argv[1:]
    await redis.incr(ledger.PENDING_KEY + ':ready')
    while not (data := await redis.get(ledger.PENDING_KEY + ':snapshot')):
        await asyncio.sleep(.01)
    print(await attempt(redis, json.loads(data)))
    await redis.aclose()
asyncio.run(asyncio.wait_for(run(), 25))
"""


@pytest.mark.asyncio
async def test_five_processes_one_snapshot(redis, quota):
    # Запас 150. Каждый синтетический ответ стоит 103 кредита.
    keys = [ledger.PENDING_KEY, ledger.HISTORY_KEY, ledger.EVENTS_KEY, ledger.UNKNOWN_KEY,
            plans.PROFILE_KEY, plans.PRICING_KEY, plans.HTTP_LIMITS_KEY, http.STARTS, http.ACTIVE, http.PAUSE]
    children = []
    try:
        for _ in range(5):
            children.append(await asyncio.create_subprocess_exec(
                sys.executable, "-B", "-c", _CHILD, *keys, stdout=asyncio.subprocess.PIPE))
        async with asyncio.timeout(25):
            while await redis.get(quota + ":ready") != "5":
                assert all(p.returncode is None for p in children)
                await asyncio.sleep(.02)
            await redis.set(quota + ":snapshot", json.dumps(snapshot()))
            outputs = await asyncio.gather(*(p.communicate() for p in children))
        assert all(p.returncode == 0 for p in children)
        assert sorted(out.strip() for out, _ in outputs) == [b"sent"] + 4 * [b"wait"]
        assert await ledger.credit_usage(redis, window_seconds=14400) == 103
        assert await redis.zcard(ledger.PENDING_KEY) == await redis.zcard(ledger.UNKNOWN_KEY) == 0
    finally:
        for p in children:
            if p.returncode is None:
                p.kill()
            await p.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [asyncio.CancelledError(), TimeoutError(), None])
async def test_unknown_keeps_hold_across_fresh_balance(redis, quota, error):
    if error is None:
        await attempt(redis, snapshot(reset=0), usage=False)
    else:
        with pytest.raises(type(error)):
            await attempt(redis, snapshot(reset=0), error=error)
    assert await attempt(redis, snapshot()) == "wait"
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    assert await redis.zcard(ledger.UNKNOWN_KEY) == 1
    holds = await redis.hvals(quota + ":holds:v1")
    assert len(holds) == 1
    amount, until = json.loads(holds[0])
    assert amount == 105 and until == 0


@pytest.mark.asyncio
async def test_confirmed_rejection_releases_quota(redis, quota):
    error = RuntimeError("rejected")
    error.status_code = 400
    with pytest.raises(RuntimeError, match="rejected"):
        await attempt(redis, snapshot(), error=error)
    assert not await redis.exists(quota + ":holds:v1")
    assert await attempt(redis, snapshot()) == "sent"
    assert await redis.zcard(ledger.PENDING_KEY) == await redis.zcard(ledger.UNKNOWN_KEY) == 0


@pytest.mark.asyncio
async def test_stale_snapshot_and_reset_cannot_dispatch(redis, quota):
    stale = snapshot()
    stale["request_started_at"] -= 6
    assert await attempt(redis, stale) == "wait"
    assert await attempt(redis, snapshot(reset=time.time() - .1)) == "wait"
    assert await redis.zcard(ledger.PENDING_KEY) == 0
    assert not await redis.exists(quota + ":holds:v1")


@pytest.mark.asyncio
async def test_settled_hold_pruned_only_after_grace(redis, quota):
    key = quota + ":holds:v1"
    await redis.hset(key, "old", json.dumps([100, time.time() + 20]))
    assert await attempt(redis, snapshot()) == "wait"
    await redis.hset(key, "old", json.dumps([100, time.time() - 10]))
    assert await attempt(redis, snapshot()) == "sent"
    assert not await redis.hexists(key, "old")
    amount, until = json.loads((await redis.hvals(key))[0])
    assert amount == 103 and time.time() + 5 < until <= time.time() + 8


@pytest.mark.asyncio
async def test_corrupt_storage_does_not_dispatch(redis, quota):
    await redis.set(quota + ":holds:v1", "unexpected type")
    assert await attempt(redis, snapshot()) == "wait"
    assert await redis.zcard(ledger.PENDING_KEY) == await redis.zcard(ledger.UNKNOWN_KEY) == 0


@pytest.mark.asyncio
async def test_cancellation_between_reservation_and_post(redis, quota, monkeypatch):
    from worker import wormsoft_reservations as holds
    original = holds.reserve
    acquired, resume = asyncio.Event(), asyncio.Event()

    async def stalled(*args):
        await original(*args)
        acquired.set()
        await resume.wait()

    monkeypatch.setattr(holds, "reserve", stalled)
    task = asyncio.create_task(attempt(redis, snapshot()))
    await asyncio.wait_for(acquired.wait(), 3)
    task.cancel()
    resume.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not await redis.exists(quota + ":holds:v1")
    assert await redis.zcard(ledger.PENDING_KEY) == await redis.zcard(ledger.UNKNOWN_KEY) == 0


@pytest.mark.asyncio
async def test_reserve_prices_both_cache_extremes(redis, quota):
    from worker.wormsoft_reservations import estimate_reserve
    from worker.wormsoft_credit_estimator import WormsoftCreditEstimator
    estimator = WormsoftCreditEstimator(rates_by_model={MODEL: dict(input=1, output=3, cache=2)})
    assert estimate_reserve(estimator, MODEL, REQUEST["messages"], 100) == 580
    image = dict(content=[dict(type="text", text="x"), dict(type="image_url", image_url={})])
    assert estimate_reserve(estimator, MODEL, [image], 100) == (128 + 1 + 16384) * 2 + 300


@pytest.mark.asyncio
async def test_estimate_alone_never_buys_paid_fallback(redis, quota):
    assert await attempt(redis, snapshot(left=25104)) == "wait"
    assert not await redis.exists(quota + ":holds:v1")
    assert await redis.zcard(ledger.PENDING_KEY) == 0


@pytest.mark.asyncio
async def test_unknown_survives_reset_until_single_attempt_reconciled(redis, quota):
    from worker.wormsoft_reservations import reconcile
    await attempt(redis, snapshot(reset=time.time() + .2), usage=False)
    await asyncio.sleep(.25)
    assert await attempt(redis, snapshot()) == "wait"
    key = quota + ":holds:v1"
    [(request_id, expected)] = (await redis.hgetall(key)).items()
    evidence = "a" * 64
    assert not await reconcile(redis, request_id, expected="stale", evidence_sha256=evidence)
    assert await reconcile(redis, request_id, expected=expected, evidence_sha256=evidence)
    assert not await reconcile(redis, request_id, expected=expected, evidence_sha256=evidence)
    assert await attempt(redis, snapshot()) == "wait"  # исключаем старые снимки
    assert json.loads(await redis.hget(key + ":reconciled", request_id))[0] == evidence
    assert await redis.zcard(ledger.UNKNOWN_KEY) == 1
    assert await redis.zcard(ledger.EVENTS_KEY) == 0


@pytest.mark.asyncio
async def test_pending_cannot_be_reconciled(redis, quota):
    from worker.wormsoft_reservations import reconcile
    request_id = await ledger.begin_credit_request(redis)
    await redis.hset(quota + ":holds:v1", request_id, "[120,0]")
    assert not await reconcile(redis, request_id, expected="[120,0]", evidence_sha256="b" * 64)
    assert await attempt(redis, snapshot()) == "wait"


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "delay", "plan", "limits", "legacy", "shadow", "reset"])
async def test_snapshot_is_single_use_and_bound_to_admission(redis, runtime, quota, monkeypatch, change):
    from worker.wormsoft_credit_guard import WormsoftAdmission, WormsoftCreditGuard
    from worker.provider_budget_manager import ProviderBudgetManager
    from worker.provider_adapters import WormsoftAdapter
    from worker.llm_types import GigaChatResponse
    from shared.llm_control_plane import ProviderExecutionRequest

    if change == "legacy":
        await redis.delete(plans.HTTP_LIMITS_KEY)
    get = AsyncMock(side_effect=lambda *args: snapshot(left=490000))
    monkeypatch.setattr("worker.wormsoft_credit_guard.fetch_account_balance", get)
    monkeypatch.setattr("shared.wormsoft_account_balance.fetch_account_balance", get)
    guard = WormsoftCreditGuard(ProviderBudgetManager(redis=redis, settings=runtime), settings=runtime)
    admission = WormsoftAdmission(MODEL)
    ok, _ = await guard.allow(provider="wormsoft", requested_model=MODEL, admission=admission,
                              execution_role="shadow" if change == "shadow" else "primary")
    assert ok and get.await_count == 1
    if change == "delay":
        admission.balance["request_started_at"] -= 2
    if change == "reset":
        admission.balance["subscriptionLimitResetAt"] = time.time() - .1
    if change == "plan":
        await select(redis, 500000, 14400)
    if change == "limits":
        await redis.set(plans.HTTP_LIMITS_KEY, json.dumps({"simple": dict(
            rate_limit_requests=90, rate_limit_seconds=60, concurrent_requests=3)}))

    async def chat(*, accounting, **kwargs):
        await accounting.prepare()
        await accounting.begin(messages=REQUEST["messages"], max_tokens=100)
        await accounting.settle(SimpleNamespace(usage=SimpleNamespace(prompt_tokens=100, completion_tokens=100)))
        return GigaChatResponse(content="ok", model=MODEL, provider="wormsoft")

    adapter = WormsoftAdapter(service_name="worker", settings=runtime, redis=redis,
                              text_client=SimpleNamespace(chat=chat))
    request = ProviderExecutionRequest(system="s", user="u", task="concepts",
                                       task_family="text_generation", model=MODEL)
    response = await adapter.execute(request, admission=admission)
    assert response.wormsoft_credit_cost == 103
    [event] = await redis.zrange(ledger.EVENTS_KEY, 0, -1)
    assert event.split(":")[1] == response.wormsoft_accounting_id
    assert await redis.hexists(quota + ":holds:v1", response.wormsoft_accounting_id)
    assert get.await_count == (1 if change == "none" else 2)
    assert admission.balance is None
