"""Сверка удержанных кредитов на изолированном Redis без запросов к Wormsoft."""
from types import SimpleNamespace

import pytest

from shared import wormsoft_credit_ledger as ledger
from tests import test_wormsoft_credit_ledger
from worker import wormsoft_reservations as holds
from worker.wormsoft_monitor import snapshot


redis = test_wormsoft_credit_ledger.redis


@pytest.mark.parametrize("configured,expected", [
    (.7, .7), (.95, .95), (1, .95), (1.5, .95), (0, 0), (-1, 0),
    (float("nan"), 0), (float("inf"), 0), (None, 0),
])
def test_operator_cannot_exceed_95_percent(configured, expected):
    assert holds.hard_cap_ratio(SimpleNamespace(wormsoft_credit_hard_cap_ratio=configured)) == expected


async def test_monitor_is_read_only_and_distinguishes_held_from_settled(redis):
    now = (await redis.time())[0]
    await redis.zadd(ledger.PENDING_KEY, {"a": now, "b": now - ledger.PENDING_GRACE_SECONDS - 2})
    records = {"a": "[10,0]", "b": "[20,0]", "c": "[30,0]", "d": f"[40,{now+5}]", "e": "[50,1]"}
    try:
        await redis.hset(holds._key(), mapping=records)
        data, timestamp = await snapshot(redis)
        assert timestamp >= now
        assert data == {"pending": (1, 10), "overdue": (1, 20), "unresolved": (1, 30), "orphan": (0, None)}
        assert await redis.hgetall(holds._key()) == records
        await redis.hdel(holds._key(), "c")
        assert (await snapshot(redis))[0]["unresolved"] == (0, 0)
    finally:
        await redis.delete(holds._key())


async def test_attempt_interrupted_between_begin_and_hold(redis):
    now = (await redis.time())[0]
    await redis.zadd(ledger.PENDING_KEY, {"late": now-200, "fresh": now})
    data, _ = await snapshot(redis)
    assert data["orphan"] == (1, None)
    assert data["overdue"] == (0, 0)
    assert await redis.zcard(ledger.PENDING_KEY) == 2
