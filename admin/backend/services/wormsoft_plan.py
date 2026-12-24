"""Persist the explicit subscription selection and publish its runtime revision."""
import json

from sqlalchemy import text

from admin.backend.db import get_engine
from shared.config import get_settings
from shared.redis_client import get_client
from shared.wormsoft_plan import PROFILE_DB_KEY, PROFILE_KEY, PRICING_KEY, WormsoftPlan


def plan_from_catalog(catalog, plan_id, requests_per_minute):
    if catalog.get("status") != "ok" or catalog.get("stale"):
        raise ValueError("Каталог недоступен или устарел; текущий тариф сохранён")
    item = next((p for p in catalog.get("plans", []) if p["id"] == plan_id), None)
    if item is None:
        raise ValueError("Тариф отсутствует в каталоге")
    return WormsoftPlan(plan_id=plan_id, credit_limit=item["amount"], window_seconds=item["seconds"],
        price_rub=item["price"], period_days=item["period_days"], requests_per_minute=requests_per_minute)


async def publish_current_plan():
    # Serialize readers/publishers with writers so an older save cannot win in Redis.
    async with get_engine().begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(813601)"))
        result = await conn.execute(text("SELECT value FROM admin_runtime_settings WHERE key=:key"), {"key": PROFILE_DB_KEY})
        value = result.scalar_one_or_none()
        if value is None:
            return None
        profile = WormsoftPlan.model_validate(json.loads(value) if isinstance(value, str) else value)
        await get_client().set(PROFILE_KEY, profile.model_dump_json())
        return profile


async def save_plan(profile: WormsoftPlan, expected_revision: str | None):
    async with get_engine().begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(813601)"))
        result = await conn.execute(text("SELECT value FROM admin_runtime_settings WHERE key=:key"), {"key": PROFILE_DB_KEY})
        previous = result.scalar_one_or_none()
        if isinstance(previous, str):
            previous = json.loads(previous)
        if (previous or {}).get("revision") != expected_revision:
            raise ValueError("Тариф уже изменён: обновите страницу")
        await conn.execute(text("""INSERT INTO admin_runtime_settings(key,value,updated_at)
            VALUES (:key,CAST(:value AS jsonb),NOW()) ON CONFLICT(key)
            DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()"""),
            {"key": PROFILE_DB_KEY, "value": profile.model_dump_json()})
    return await publish_current_plan()


async def plan_snapshot():
    profile = await publish_current_plan()
    client = get_client()
    from shared.wormsoft_credit_ledger import credit_history, credit_usage
    result = {"profile": profile.model_dump() if profile else None,
              "enabled": get_settings().wormsoft_runtime_profile_enabled,
              "observed": {}, "history": None, "usage": None, "error": None}
    for service in ("worker", "admin", "mcp"):
        raw = await client.get(f"runtime:wormsoft:observed:{service}")
        result["observed"][service] = json.loads(raw) if raw else None
    raw_pricing = await client.get(PRICING_KEY)
    result["pricing_fetched_at"] = json.loads(raw_pricing).get("fetched_at") if raw_pricing else None
    if profile:
        try:
            result["history"] = await credit_history(client, window_seconds=profile.window_seconds)
            result["usage"] = await credit_usage(client, window_seconds=profile.window_seconds)
        except Exception:
            result["error"] = "История расхода недоступна; запросы wormsoft ограничены"
    return result


async def sync_selected_catalog(catalog):
    if not get_settings().wormsoft_runtime_profile_enabled or catalog.get("status") != "ok":
        return
    current = await publish_current_plan()
    if current is None:
        return
    candidate = plan_from_catalog(catalog, current.plan_id, current.requests_per_minute)
    fields = ("credit_limit", "window_seconds", "price_rub", "period_days")
    if any(getattr(candidate, field) != getattr(current, field) for field in fields):
        await save_plan(candidate, current.revision)
