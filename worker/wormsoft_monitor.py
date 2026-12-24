"""Снимок резервов всех клиентов Frontier без обращения к поставщику."""
import asyncio
import logging

from shared import metrics, wormsoft_credit_ledger as ledger
from shared.redis_client import get_client
from worker import wormsoft_reservations as reservations

logger = logging.getLogger(__name__)

_SNAPSHOT = """
local now = tonumber(redis.call('TIME')[1])
local rows = redis.call('HGETALL', KEYS[1])
local out = {0, 0, 0, 0, 0, 0, now}
for i=1,#rows,2 do
    local entry = cjson.decode(rows[i+1])
    if type(entry[1]) ~= 'number' or entry[1] < 0 or
       type(entry[2]) ~= 'number' or entry[2] < 0 then
        return redis.error_reply('invalid credit hold')
    end
    if entry[2] == 0 then
        local started = tonumber(redis.call('ZSCORE', KEYS[2], rows[i]))
        local index = 1
        if not started then index = 5
        elseif started <= now - tonumber(ARGV[1]) then index = 3 end
        out[index] = out[index] + 1
        out[index+1] = out[index+1] + entry[1]
    end
end
-- Сбой после begin, но до reserve оставляет только запись в ZSET.
local late = redis.call('ZCOUNT', KEYS[2], '-inf', now - tonumber(ARGV[1]))
out[8] = math.max(0, late - out[3])
return out
"""


async def snapshot(redis):
    values = await redis.execute_command(
        "EVAL_RO", _SNAPSHOT, 2, reservations._key(), ledger.PENDING_KEY, ledger.PENDING_GRACE_SECONDS,
    )
    states = ("pending", "overdue", "unresolved")
    data = {name: (values[2*i], values[2*i+1]) for i, name in enumerate(states)}
    data["orphan"] = (values[7], None)
    return data, values[6]


async def monitor():
    if metrics.WORMSOFT_RESERVATION_COUNT is None:
        return
    while True:
        try:
            async with asyncio.timeout(10):
                data, observed = await snapshot(get_client())
            for state, (count, credits) in data.items():
                metrics.WORMSOFT_RESERVATION_COUNT.labels(state=state).set(count)
                if credits is not None:
                    metrics.WORMSOFT_RESERVATION_CREDITS.labels(state=state).set(credits)
            metrics.WORMSOFT_RESERVATION_OBSERVED.set(observed)
        except Exception as exc:
            logger.warning("wormsoft_reservation_snapshot_failed error_type=%s", type(exc).__name__)
        await asyncio.sleep(60)
