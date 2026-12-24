"""Общий лимит HTTP для чтений баланса и генераций Frontier."""
from __future__ import annotations

import asyncio
import logging
import math
import time
import uuid
from contextlib import asynccontextmanager
from email.utils import parsedate_to_datetime

logger = logging.getLogger(__name__)

class CapacityWait(RuntimeError):
    """Локальный лимит занят. Запрос модели не отправлен."""


STARTS = "wormsoft:http:starts"
ACTIVE = "wormsoft:http:active"
PAUSE = "wormsoft:quarantine_until"

_ACQUIRE = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local pause = tonumber(redis.call('GET', KEYS[3]) or '0')
if pause > now then return -1 end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[1]) then
  local first = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  return math.ceil(1000 * (tonumber(first[2]) + tonumber(ARGV[2]) - now))
end
if redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[3]) then return 100 end
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[5]), ARGV[4])
return 0
"""

_EXTEND = """
local until_ts = tonumber(ARGV[1])
if until_ts > tonumber(redis.call('GET', KEYS[1]) or '0') then
    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
end
return 1
"""


def retry_at(error):
    response = getattr(error, "response", None)
    if getattr(response, "status_code", None) != 429:
        return None
    raw = response.headers.get("retry-after", "")
    try:
        until = time.time() + float(raw)
    except (TypeError, ValueError):
        try:
            until = parsedate_to_datetime(raw).timestamp()
        except (ValueError, TypeError, OverflowError):
            return None
    return until if math.isfinite(until) and until > time.time() else None


async def extend_pause(redis, until):
    ttl = max(1, math.ceil(until - time.time()))
    await redis.eval(_EXTEND, 1, PAUSE, str(until), ttl)


@asynccontextmanager
async def http_slot(redis, profile, *, lease_seconds, wait_seconds):
    # Старые профили продолжают использовать прежний guard до обновления каталога.
    limits = profile.http_limits
    if limits is None:
        yield
        return
    token = uuid.uuid4().hex
    deadline = time.monotonic() + wait_seconds
    while True:
        wait_ms = await redis.eval(
            _ACQUIRE, 3, STARTS, ACTIVE, PAUSE, limits.rate_limit_requests,
            limits.rate_limit_seconds, limits.concurrent_requests, token, lease_seconds,
        )
        if wait_ms < 0:
            raise RuntimeError("guard_quarantine")
        if not wait_ms:
            break
        if time.monotonic() + wait_ms / 1000 > deadline:
            raise CapacityWait("wormsoft_http_capacity")
        await asyncio.sleep(wait_ms / 1000)
    try:
        yield
    except Exception as exc:
        until = retry_at(exc)
        if until:
            try:
                await extend_pause(redis, until)
            except Exception:
                logger.warning("wormsoft_retry_after_write_failed")
        raise
    finally:
        try:
            await redis.zrem(ACTIVE, token)
        except Exception:
            # Истечение аренды восстановит слот. Ответ мог быть уже оплачен.
            logger.warning("wormsoft_http_slot_release_failed")
