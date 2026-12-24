"""Контекст и защита платных этапов от повторной доставки события."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
import uuid
from contextvars import ContextVar
from functools import wraps
from copy import copy
from dataclasses import asdict, dataclass

from shared.redis_client import STREAM_MAXLEN
from worker.llm_types import GigaChatUsage

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Scope:
    workspace_id: str = ""
    post_id: str = ""
    stage: str = ""
    operation: str = ""
    prompt_version: str = ""


scope = ContextVar("enrichment_scope", default=Scope())


@dataclass
class Dispatch:
    potentially_billed: bool = False
    uncertain: bool = False


dispatch = ContextVar("enrichment_dispatch", default=None)


# Пока сообщение не завершено, результат не должен вытесняться по TTL.
# После ACK даём сутки для запоздалых дублей. Не трогаем чужой pending/unknown.
_delivery = ContextVar("paid_stage_delivery", default=None)


def stage_delivery(method):
    @wraps(method)
    async def wrapped(*args, **kwargs):
        token = _delivery.set({})
        try:
            return await method(*args, **kwargs)
        finally:
            _delivery.reset(token)
    return wrapped


async def release_stages():
    for key, (redis, value) in (_delivery.get() or {}).items():
        try:
            await redis.eval(
                "if redis.call('GET',KEYS[1]) == ARGV[1] then "
                "return redis.call('EXPIRE',KEYS[1],86400) end return 0",
                1, key, value,
            )
        except Exception as exc:
            # ACK уже выполнен. При сбое безопаснее оставить результат без TTL.
            logger.warning("stage_expiry_failed key=%s error_type=%s", key, type(exc).__name__)


async def _retain_result(redis, key, value):
    tracked = _delivery.get()
    if tracked is not None:
        ok = await redis.eval(
            "if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end "
            "redis.call('PERSIST',KEYS[1]) return 1", 1, key, value,
        )
        if not ok:
            raise UnresolvedStage(f"lost_stage {key}")
        tracked[key] = redis, value


class UnresolvedStage(RuntimeError):
    """Есть незавершённая попытка. Не пересылать задание и не затирать статус."""


class InvalidStage(ValueError):  # терминальная ошибка этапа
    """Проверенные варианты исчерпаны. Нужен разбор, повтор всего поста запрещён."""


class UnknownStage(InvalidStage):
    """Требуется ручная сверка списания, автоматическое повторение запрещено."""


# Маркер до обращения к роутеру переживает отмену и падение процесса.
# Записывать результат может только тот, кто захватил этап.
_FINISH = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == '' then
  redis.call('DEL', KEYS[1])
elseif ARGV[2] == 'unknown' or ARGV[3] == 'retain' then
  redis.call('SET', KEYS[1], ARGV[2])
else
  redis.call('SET', KEYS[1], ARGV[2], 'EX', 86400)
end
return 1
"""


def _digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


# Повтор после потери ответа или конкурирующий consumer не должны
# публиковать ещё одну копию. При ошибке XADD оригинал остаётся в PEL.
_DEFER = """
if #redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1) == 0 then
    return 0
end
redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[3], '*', unpack(ARGV, 4))
return redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
"""


async def requeue_pending(client, stream, group, msg_id, payload):
    """Переносим только неподтверждённое сообщение в пределах того же stream."""
    fields = [part for pair in payload.items() for part in pair]
    return await client.redis.eval(_DEFER, 1, stream, group, msg_id, STREAM_MAXLEN, *fields)


async def defer_capacity(client, stream, group, msg_id, data):
    """У локальной очереди свой backoff. Счётчики попыток LLM не меняются."""
    count = max(0, min(5, int(data.get("capacity_defer", 0))))
    delay = min(30, 2 ** (count + 1))
    logger.info("llm_capacity_deferred stream=%s msg=%s delay=%s", stream, msg_id, delay)
    await asyncio.sleep(delay)
    # Данные поступают из XREADGROUP как строки. Сохраняем их без повторного JSON.
    payload = {**data, "capacity_defer": str(min(count + 1, 5))}
    await requeue_pending(client, stream, group, msg_id, payload)


async def run_stage(redis, workspace_id, post_id, stage, task, chain, **inputs):
    # Контекст и last_meta принадлежат конкретному вызову даже при общем клиенте.
    local = copy(chain)
    version = _digest([getattr(local, "_system", ""), getattr(local, "_template", "")])[:16]
    operation = _digest([str(workspace_id), str(post_id), stage, task, version, inputs])
    ctx = Scope(str(workspace_id), str(post_id), stage, operation, version)
    key = "frontier:enrichment:v1:" + operation
    owner = f"pending:{int(time.time())}:{uuid.uuid4().hex}"
    if redis is not None and not await redis.set(key, owner, nx=True):
        raw = await redis.get(key)
        if isinstance(raw, bytes):
            raw = raw.decode()
        if raw == "unknown" or (raw and raw.startswith("pending:") and time.time() - int(raw.split(":")[1]) > 900):
            raise UnknownStage(f"unknown_charge {task} {operation}")
        if not raw or raw.startswith("pending:"):
            raise UnresolvedStage(f"unresolved_stage {task} {operation}")
        await _retain_result(redis, key, raw)
        stored = json.loads(raw)
        if stored["status"] == "invalid":
            raise InvalidStage(f"invalid_response {task}")
        if stored["status"] != "complete":  # неизвестная версия формата
            raise UnresolvedStage(f"unknown_stage {task} {operation}")
        logger.info("llm_stage_reused operation=%s task=%s", operation, task)
        result, meta = stored["result"], stored["meta"]
        record, field = (result, "_usage") if task == "relevance" else (meta, "usage")
        if isinstance(record.get(field), dict):
            record[field] = GigaChatUsage(**record[field])
        return result, meta

    state = Dispatch()
    # Исключение до отправки освобождает ключ. Отмена процесса оставляет pending.
    dispatch_token = dispatch.set(state)
    token = scope.set(ctx)
    try:
        try:
            result = await local.run(**inputs)
            if state.uncertain:
                raise UnknownStage(f"unknown_charge {task} {operation}")
            meta = dict(getattr(local, "last_meta", {}) or {})
            info = result if task == "relevance" else meta
            failed = info.get("_llm_status", info.get("status")) == "failed"
            error = str(info.get("_llm_error", info.get("error")) or "")
            invalid = failed and (info.get("invalid_response") is True or error.startswith("invalid_response"))
            if failed and not invalid:
                raise RuntimeError(f"failed_stage {task}")
        except Exception:
            if redis is not None:
                if state.potentially_billed or state.uncertain:
                    await redis.eval(_FINISH, 1, key, owner, "unknown")
                    raise UnknownStage(f"unknown_charge {task} {operation}") from None
                await redis.eval(_FINISH, 1, key, owner, "")
            raise
        if redis is not None:
            payload = {"status": "invalid"} if invalid else {
                "status": "complete", "result": result, "meta": meta,
            }
            encoded = json.dumps(payload, default=asdict, allow_nan=False, ensure_ascii=False)
            tracked = _delivery.get()
            retention = "retain" if tracked is not None else "ttl"
            if not await redis.eval(_FINISH, 1, key, owner, encoded, retention):
                raise UnresolvedStage(f"lost_stage {task} {operation}")
            if tracked is not None:
                tracked[key] = redis, encoded
        if invalid:
            raise InvalidStage(f"invalid_response {task}")
        return result, meta
    finally:
        scope.reset(token)
        dispatch.reset(dispatch_token)

async def embed_document(client, text, settings):
    """Переждать сбой Cloud.ru в текущей доставке, не повторяя оплаченные цепочки."""
    if getattr(settings, "embeddings_provider", "") != "cloudru":
        return await client.embed(text, purpose="document")
    from openai import APIConnectionError

    cooldown = max(1, int(settings.llm_circuit_provider_quarantine_sec or 300))
    model = settings.gigachat_embeddings_model
    breaker = getattr(client, "_circuit_breaker", None)
    for attempt in range(4):
        try:
            return await client.embed(text, purpose="document")
        except Exception as exc:
            status = getattr(exc, "status_code", None)
            transient = isinstance(exc, (TimeoutError, ConnectionError, APIConnectionError)) or (
                isinstance(status, int) and (status == 429 or 500 <= status < 600)
            )
            # При открытой цепи роутер возвращает RuntimeError до HTTP-запроса.
            if not transient and isinstance(exc, RuntimeError) and breaker is not None:
                allowed, _ = await breaker.reserve("cloudru", model)
                transient = not allowed
            if not transient or attempt == 3:
                raise
            logger.warning("embedding_deferred attempt=%d error_type=%s wait_s=%d",
                           attempt + 1, type(exc).__name__, cooldown + 1)
            await asyncio.sleep(cooldown + 1)
