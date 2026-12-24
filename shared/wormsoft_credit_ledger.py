"""Window-independent Wormsoft credit events in Redis.

Migration is external and must stop all old writers, copy retained v2 sorted-set
members with their original scores into EVENTS_KEY, then create the persistent
HISTORY_KEY hash with ``known_since`` and ``last_event_at`` epoch seconds.
``known_since`` is the first instant from which history is complete;
``last_event_at`` is the maximum imported score, or 0 only for a genuinely
empty ledger. Neither API initializes missing metadata: Redis loss must fail
closed rather than look like zero spend.
"""

from __future__ import annotations

import math
import re
import uuid

EVENTS_KEY = "llm:budget:credit_events:v3:wormsoft"
HISTORY_KEY = "llm:budget:credit_history:v3:wormsoft"
UNKNOWN_KEY = "llm:budget:credit_unknown:v3:wormsoft"
PENDING_KEY = "llm:budget:credit_pending:v3:wormsoft"
RETENTION_SECONDS = 31 * 24 * 3600
MAX_WINDOW_SECONDS = 30 * 24 * 3600
PENDING_GRACE_SECONDS = 180


_LEDGER_LUA = """
local events_key = KEYS[1]
local history_key = KEYS[2]
local pending_key = KEYS[3]
local unknown_key = KEYS[4]
local window = tonumber(ARGV[1])
local amount = tonumber(ARGV[2])
local event_id = ARGV[3]
local retention = tonumber(ARGV[4])
local request_id = ARGV[5]
local action = ARGV[6]
local pending_grace = tonumber(ARGV[7])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) + tonumber(clock[2]) / 1000000

if redis.call('TYPE', history_key).ok ~= 'hash' then
    return redis.error_reply('wormsoft history metadata missing or invalid')
end
local known_since = tonumber(redis.call('HGET', history_key, 'known_since'))
local last_event_at = tonumber(redis.call('HGET', history_key, 'last_event_at'))
if not known_since or not last_event_at or known_since <= 0 or
   known_since > now or last_event_at < 0 or last_event_at > now then
    return redis.error_reply('wormsoft history metadata missing or invalid')
end
if redis.call('TYPE', events_key).ok ~= 'none' and
   redis.call('TYPE', events_key).ok ~= 'zset' then
    return redis.error_reply('wormsoft events key has invalid type')
end
if redis.call('EXISTS', events_key) == 0 and
   last_event_at > 0 and last_event_at > now - retention then
    return redis.error_reply('wormsoft events key missing for retained event')
end
local pending_type = redis.call('TYPE', pending_key).ok
if pending_type ~= 'none' and pending_type ~= 'zset' then
    return redis.error_reply('wormsoft pending key has invalid type')
end
if redis.call('TTL', pending_key) >= 0 then
    return redis.error_reply('wormsoft pending key must be durable')
end
if action == 'usage' and request_id ~= '' then
    local pending_at = tonumber(redis.call('ZSCORE', pending_key, request_id))
    if not pending_at or pending_at <= now - retention then
        return redis.error_reply('wormsoft pending request missing')
    end
end

redis.call('ZREMRANGEBYSCORE', pending_key, '-inf', now - retention)
if action == 'begin' then
    if redis.call('ZADD', pending_key, 'NX', now, event_id) ~= 1 then
        return redis.error_reply('wormsoft pending request already exists')
    end
    return {event_id}
end
if action == 'cancel' then
    return {tostring(redis.call('ZREM', pending_key, request_id))}
end

local unknown_type = redis.call('TYPE', unknown_key).ok
if unknown_type ~= 'none' and unknown_type ~= 'zset' then
    return redis.error_reply('wormsoft unknown key has invalid type')
end
if redis.call('TTL', unknown_key) >= 0 then
    return redis.error_reply('wormsoft unknown key must be durable')
end
redis.call('ZREMRANGEBYSCORE', unknown_key, '-inf', now - retention)
local cutoff = now - window
local unknown_count = redis.call('ZCOUNT', unknown_key, '(' .. tostring(cutoff), '+inf')
local latest_unknown = redis.call('ZREVRANGE', unknown_key, 0, 0, 'WITHSCORES')
local members = redis.call('ZRANGEBYSCORE', events_key, '(' .. tostring(cutoff), '+inf')
local total = 0
for _, member in ipairs(members) do
    local credits = tonumber(string.match(member, '([^:]+)$'))
    if not credits or credits < 0 or credits ~= credits or credits == math.huge then
        return redis.error_reply('wormsoft credit event is invalid')
    end
    total = total + credits
end
redis.call('ZREMRANGEBYSCORE', events_key, '-inf', now - retention)
if amount > 0 then
    local member = string.format('%.6f', now) .. ':' .. event_id .. ':' .. ARGV[2]
    redis.call('ZADD', events_key, now, member)
    redis.call('HSET', history_key, 'last_event_at', tostring(now))
    total = total + amount
end
if action == 'usage' and request_id ~= '' then
    redis.call('ZREM', pending_key, request_id)
end
if redis.call('EXISTS', events_key) == 1 then
    redis.call('EXPIRE', events_key, retention)
end
local pending_count = redis.call('ZCARD', pending_key)
local overdue = redis.call('ZRANGEBYSCORE', pending_key,
    '(' .. tostring(now - window), '(' .. tostring(now - pending_grace),
    'WITHSCORES')
local overdue_count = #overdue / 2
local latest_overdue = 0
if #overdue > 0 then
    latest_overdue = tonumber(overdue[#overdue])
end
return {tostring(total), tostring(known_since), tostring(now),
    tostring(pending_count), tostring(overdue_count), tostring(latest_overdue), tostring(unknown_count), latest_unknown[2] or '0'}
"""


def _window(window_seconds: int) -> int:
    if isinstance(window_seconds, bool) or not isinstance(window_seconds, int):
        raise ValueError("window_seconds must be an integer")
    if not 0 < window_seconds <= MAX_WINDOW_SECONDS:
        raise ValueError("window_seconds must be between 1 and 30 days")
    return window_seconds


async def _evaluate(
    redis,
    *,
    window_seconds: int,
    credits: float,
    request_id: str = "",
    action: str = "usage",
    event_id: str = "",
) -> list:
    window = _window(window_seconds)
    amount = float(credits)
    if not math.isfinite(amount) or amount < 0:
        raise ValueError("credits must be finite and nonnegative")
    result = await redis.eval(
        _LEDGER_LUA,
        4,
        EVENTS_KEY,
        HISTORY_KEY,
        PENDING_KEY,
        UNKNOWN_KEY,
        window,
        format(amount, ".17g"),
        event_id or uuid.uuid4().hex,
        RETENTION_SECONDS,
        request_id,
        action,
        PENDING_GRACE_SECONDS,
    )
    return result


async def credit_usage(
    redis, *, window_seconds: int, credits: float = 0.0, request_id: str = ""
) -> float:
    """Atomically add credits, if positive, and return usage in the requested window."""
    # Привязываем событие к credit_id из журнала попыток. Для старых
    # произвольных идентификаторов сохраняем исходный формат UUID.
    event_id = request_id if re.fullmatch(r"[a-f0-9]{32}", request_id or "") else ""
    result = await _evaluate(
        redis, window_seconds=window_seconds, credits=credits, request_id=request_id,
        event_id=event_id,
    )
    return float(result[0])


async def credit_history(redis, *, window_seconds: int) -> dict[str, bool | float]:
    """Report when a requested window has complete accounting history."""
    result = await _evaluate(
        redis, window_seconds=window_seconds, credits=0.0, action="history"
    )
    known_since = float(result[1])
    now = float(result[2])
    overdue_count = int(result[4])
    complete_at = known_since + window_seconds
    if overdue_count:
        complete_at = max(complete_at, float(result[5]) + window_seconds)
    if int(result[6]):
        complete_at = max(complete_at, float(result[7]) + window_seconds)
    return {
        "complete": now >= complete_at and overdue_count == 0 and int(result[6]) == 0,
        "unknown_count": int(result[6]),
        "known_since": known_since,
        "complete_at": complete_at,
        "pending_count": int(result[3]),
        "overdue_count": overdue_count,
    }


async def begin_credit_request(redis, *, request_id: str = "") -> str:
    """Persist a request marker before dispatching a potentially billable call."""
    result = await _evaluate(redis, window_seconds=1, credits=0.0, action="begin", event_id=request_id)
    return result[0].decode() if isinstance(result[0], bytes) else str(result[0])


async def cancel_credit_request(redis, request_id: str) -> bool:
    """Clear a marker only after a definitive nonbillable failure."""
    if not request_id:
        raise ValueError("request_id is required")
    result = await _evaluate(
        redis, window_seconds=1, credits=0.0, request_id=request_id, action="cancel"
    )
    return int(result[0]) == 1


_UNKNOWN_LUA = """
local kind = redis.call('TYPE', KEYS[2]).ok
if kind ~= 'none' and kind ~= 'zset' then
    return redis.error_reply('wormsoft unknown key has invalid type')
end
if redis.call('TTL', KEYS[2]) >= 0 then
    return redis.error_reply('wormsoft unknown key must be durable')
end
local started = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not started then return 0 end
redis.call('ZADD', KEYS[2], started, ARGV[1] .. '|' .. ARGV[2])
redis.call('ZREM', KEYS[1], ARGV[1])
return 1
"""


async def close_unknown_request(redis, request_id: str, reason: str) -> bool:
    """Retain an unpriced terminal attempt; never invent a zero-cost event."""
    if not request_id or not re.fullmatch(r'[a-z0-9_]{1,64}', reason):
        raise ValueError('invalid unknown request classification')
    return bool(await redis.eval(_UNKNOWN_LUA, 2, PENDING_KEY, UNKNOWN_KEY, request_id, reason))
