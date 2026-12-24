"""Резервы Frontier между чтением баланса и списанием Wormsoft."""
from __future__ import annotations

import math
import re

from shared import wormsoft_credit_ledger as ledger
from shared.wormsoft_http import CapacityWait

# После успешного ответа старые снимки ещё могут ожидать допуска.
# Храним списание дольше любого допустимого возраста снимка.
MAX_AGE = 5
SETTLED_SECONDS = MAX_AGE + 3
# Пока исход неизвестен, временной границы нет, даже при смене окна.
# Вторая ячейка равна нулю до settlement или сверки оператором.

_RESERVE = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2])/1000000
local started, reset = tonumber(ARGV[2]), tonumber(ARGV[3])
if started > now or now - started > tonumber(ARGV[4]) or
   (reset > 0 and now >= reset) then return -1 end
if not redis.call('ZSCORE', KEYS[2], ARGV[1]) then
    return redis.error_reply('missing credit marker')
end
local free, amount = tonumber(ARGV[5]), tonumber(ARGV[6])
if amount > free then return -2 end
if redis.call('TTL', KEYS[1]) >= 0 then return redis.error_reply('volatile credit holds') end
local entries = redis.call('HGETALL', KEYS[1])
for i = 1,#entries,2 do
    local entry = cjson.decode(entries[i+1])
    if type(entry[1]) ~= 'number' or entry[1] < 0 or
       type(entry[2]) ~= 'number' or entry[2] < 0 then
        return redis.error_reply('invalid credit hold')
    end
    if entry[2] > 0 and entry[2] <= now then
        redis.call('HDEL', KEYS[1], entries[i])
    else
        free = free - entry[1]
    end
end
if amount > free then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode({amount, 0}))
return 1
"""

_SETTLE = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2])/1000000
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode({tonumber(ARGV[2]), now + tonumber(ARGV[3])}))
return 1
"""


def _key():
    return ledger.PENDING_KEY + ":holds:v1"


def hard_cap_ratio(settings):
    """Оператор может ужесточить порог. Некорректное значение блокирует выдачу."""
    try:
        value = float(getattr(settings, "wormsoft_credit_hard_cap_ratio", .95))
    except (ValueError, TypeError, OverflowError):
        return 0.0
    return min(.95, value) if math.isfinite(value) and value > 0 else 0.0


def estimate_reserve(estimator, model, messages, max_tokens):
    # Эвристика для текста с запасом на шаблон. Картинка не тарифицируется
    # как текст base64. Для неё выделяем отдельный запас на визуальные токены.
    prompt = 128
    for message in messages:
        content = message["content"]
        if isinstance(content, str):
            prompt += len(content.encode("utf-8"))
        else:
            for part in content:
                if part["type"] == "image_url":
                    prompt += 16384
                elif part["type"] == "text":
                    prompt += len(part["text"].encode("utf-8"))
                else:
                    raise ValueError("unsupported wormsoft message")
    cost = max(estimator.estimate(
        requested_model=model, prompt_tokens=prompt, cached_prompt_tokens=cached,
        completion_tokens=max_tokens,
    ).total_credits for cached in (0, prompt))
    return max(1, math.ceil(cost))


async def reserve(account, messages, max_tokens):
    balance, profile = account.balance, account.profile
    ratio = hard_cap_ratio(account.settings)
    protected = profile.credit_limit - profile.credit_limit * ratio
    headroom = math.floor(balance["subscriptionLimit"] - protected)
    amount = estimate_reserve(account.estimator, account.model, messages, max_tokens)
    result = await account.redis.eval(
        _RESERVE, 2, _key(), ledger.PENDING_KEY, account.request_id,
        balance["request_started_at"], balance["subscriptionLimitResetAt"], MAX_AGE,
        headroom, amount,
    )
    if result == -2:
        raise CapacityWait("wormsoft_credit_headroom")
    if result == -1:
        raise CapacityWait("wormsoft_account_expired")
    if result != 1:
        raise CapacityWait("wormsoft_credit_reserved")


_RECONCILE = """
local current = redis.call('HGET', KEYS[1], ARGV[1])
if not current or current ~= ARGV[2] or cjson.decode(current)[2] ~= 0 then return 0 end
if redis.call('ZSCORE', KEYS[2], ARGV[1]) then return 0 end
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2])/1000000
redis.call('HSET', KEYS[3], ARGV[1], cjson.encode({ARGV[3], now}))
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode({cjson.decode(current)[1], now + tonumber(ARGV[4])}))
return 1
"""


async def reconcile(redis, request_id, *, expected, evidence_sha256):
    """Только после внешней сверки финального списания и баланса.

    CAS одного резерва. Не переписывает исторические UNKNOWN, расход или
    результат обработки. Переигрывание этапа отдельно не разрешает.
    """
    if not re.fullmatch(r"[a-f0-9]{32}", request_id) or not re.fullmatch(r"[a-f0-9]{64}", evidence_sha256):
        raise ValueError("invalid reconciliation reference")
    return bool(await redis.eval(
        _RECONCILE, 3, _key(), ledger.PENDING_KEY, _key() + ":reconciled",
        request_id, expected, evidence_sha256, SETTLED_SECONDS,
    ))


async def release(redis, request_id):
    await redis.hdel(_key(), request_id)


async def settle(redis, request_id, credits):
    await redis.eval(_SETTLE, 1, _key(), request_id, math.ceil(credits), SETTLED_SECONDS)
