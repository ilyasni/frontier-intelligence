"""Real Redis regressions for the shared Wormsoft credit history.

Set WORMSOFT_LEDGER_TEST_REDIS_URL to an isolated Redis instance to run these
integration tests. Each test uses unique key names and removes only its keys.
"""

import math
import os
import uuid

import pytest
from redis.exceptions import ResponseError

from shared import wormsoft_credit_ledger as ledger


@pytest.fixture
async def redis(monkeypatch):
    url = os.getenv("WORMSOFT_LEDGER_TEST_REDIS_URL")
    if not url:
        pytest.skip("WORMSOFT_LEDGER_TEST_REDIS_URL is not set")
    aioredis = pytest.importorskip("redis.asyncio")
    client = aioredis.from_url(url, decode_responses=True)
    suffix = uuid.uuid4().hex
    monkeypatch.setattr(ledger, "UNKNOWN_KEY", f"test:wormsoft:unknown:{suffix}")
    monkeypatch.setattr(ledger, "EVENTS_KEY", f"test:wormsoft:events:{suffix}")
    monkeypatch.setattr(ledger, "HISTORY_KEY", f"test:wormsoft:history:{suffix}")
    monkeypatch.setattr(ledger, "PENDING_KEY", f"test:wormsoft:pending:{suffix}")
    try:
        await client.ping()
        yield client
    finally:
        await client.delete(ledger.EVENTS_KEY, ledger.HISTORY_KEY, ledger.PENDING_KEY, ledger.UNKNOWN_KEY)
        await client.aclose()


async def _now(redis) -> float:
    seconds, microseconds = await redis.time()
    return seconds + microseconds / 1_000_000


@pytest.mark.integration
@pytest.mark.asyncio
async def test_window_change_preserves_older_events_and_original_members(redis) -> None:
    now = await _now(redis)
    old_member = f"{now - 4.5 * 3600:.6f}:{uuid.uuid4().hex}:7.5"
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 8 * 3600, "last_event_at": now - 4.5 * 3600},
    )
    await redis.zadd(ledger.EVENTS_KEY, {old_member: now - 4.5 * 3600})

    assert await ledger.credit_usage(redis, window_seconds=4 * 3600) == 0
    assert await ledger.credit_usage(redis, window_seconds=5 * 3600) == pytest.approx(7.5)
    assert await ledger.credit_usage(redis, window_seconds=4 * 3600, credits=2) == pytest.approx(2)
    assert await ledger.credit_usage(redis, window_seconds=5 * 3600) == pytest.approx(9.5)
    assert old_member in await redis.zrange(ledger.EVENTS_KEY, 0, -1)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_missing_history_or_expected_event_key_fails_closed(redis) -> None:
    with pytest.raises(ResponseError, match="history metadata"):
        await ledger.credit_usage(redis, window_seconds=3600, credits=1)
    with pytest.raises(ResponseError, match="history metadata"):
        await ledger.credit_history(redis, window_seconds=3600)

    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 7200, "last_event_at": now - 60},
    )
    with pytest.raises(ResponseError, match="events key"):
        await ledger.credit_usage(redis, window_seconds=3600)
    with pytest.raises(ResponseError, match="events key"):
        await ledger.credit_usage(redis, window_seconds=3600, credits=1)
    with pytest.raises(ResponseError, match="events key"):
        await ledger.credit_history(redis, window_seconds=3600)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_explicitly_empty_history_and_completeness_horizon(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 1800, "last_event_at": 0},
    )
    history = await ledger.credit_history(redis, window_seconds=3600)
    assert history["complete"] is False
    assert history["known_since"] == pytest.approx(now - 1800)
    assert history["complete_at"] == pytest.approx(now + 1800)
    assert await ledger.credit_usage(redis, window_seconds=3600) == 0
    assert await ledger.credit_usage(redis, window_seconds=3600, credits=1.25) == pytest.approx(1.25)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_natural_expiry_of_events_older_than_retention_is_allowed(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={
            "known_since": now - 40 * 24 * 3600,
            "last_event_at": now - 32 * 24 * 3600,
        },
    )
    assert await ledger.credit_usage(redis, window_seconds=30 * 24 * 3600) == 0
    history = await ledger.credit_history(redis, window_seconds=30 * 24 * 3600)
    assert history["complete"] is True


@pytest.mark.integration
@pytest.mark.asyncio
async def test_rejects_invalid_window_and_amount_without_writing(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 3600, "last_event_at": 0},
    )
    for amount in (-1, math.inf, -math.inf, math.nan):
        with pytest.raises(ValueError):
            await ledger.credit_usage(redis, window_seconds=60, credits=amount)
    for window in (0, -1, ledger.RETENTION_SECONDS, 1.5):
        with pytest.raises(ValueError):
            await ledger.credit_usage(redis, window_seconds=window)
        with pytest.raises(ValueError):
            await ledger.credit_history(redis, window_seconds=window)
    assert not await redis.exists(ledger.EVENTS_KEY)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_pending_request_is_finished_with_atomic_credit_append(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 7200, "last_event_at": 0},
    )
    request_id = await ledger.begin_credit_request(redis)
    assert await redis.zscore(ledger.PENDING_KEY, request_id) is not None
    assert await redis.ttl(ledger.PENDING_KEY) == -1
    assert await ledger.credit_usage(redis, window_seconds=3600, credits=3.5, request_id=request_id) == pytest.approx(3.5)
    assert await redis.zscore(ledger.PENDING_KEY, request_id) is None
    with pytest.raises(ResponseError, match="pending request"):
        await ledger.credit_usage(redis, window_seconds=3600, credits=3.5, request_id=request_id)
    assert await ledger.credit_usage(redis, window_seconds=3600) == pytest.approx(3.5)
    zero_credit_request = await ledger.begin_credit_request(redis)
    assert await ledger.credit_usage(
        redis, window_seconds=3600, credits=0, request_id=zero_credit_request
    ) == pytest.approx(3.5)
    assert await redis.zscore(ledger.PENDING_KEY, zero_credit_request) is None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_overdue_pending_blocks_history_until_outside_window(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 7200, "last_event_at": 0},
    )
    fresh = await ledger.begin_credit_request(redis)
    overdue = await ledger.begin_credit_request(redis)
    await redis.zadd(ledger.PENDING_KEY, {overdue: now - 181})
    history = await ledger.credit_history(redis, window_seconds=3600)
    assert history["complete"] is False
    assert history["pending_count"] == 2
    assert history["overdue_count"] == 1
    assert history["complete_at"] == pytest.approx(now - 181 + 3600, abs=1)
    assert await ledger.cancel_credit_request(redis, overdue) is True
    assert await ledger.cancel_credit_request(redis, overdue) is False
    history = await ledger.credit_history(redis, window_seconds=3600)
    assert history["complete"] is True
    assert history["pending_count"] == 1
    assert history["overdue_count"] == 0
    assert await redis.zscore(ledger.PENDING_KEY, fresh) is not None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_failed_credit_append_keeps_pending_marker(redis) -> None:
    now = await _now(redis)
    await redis.hset(
        ledger.HISTORY_KEY,
        mapping={"known_since": now - 7200, "last_event_at": 0},
    )
    request_id = await ledger.begin_credit_request(redis)
    await redis.hset(ledger.HISTORY_KEY, "last_event_at", now - 30)
    with pytest.raises(ResponseError, match="events key"):
        await ledger.credit_usage(redis, window_seconds=3600, credits=2, request_id=request_id)
    assert await redis.zscore(ledger.PENDING_KEY, request_id) is not None


@pytest.mark.integration
@pytest.mark.asyncio
async def test_begin_rejects_missing_history_before_writing_pending(redis) -> None:
    with pytest.raises(ResponseError, match="history metadata"):
        await ledger.begin_credit_request(redis)
    assert not await redis.exists(ledger.PENDING_KEY)
