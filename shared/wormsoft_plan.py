"""Selected Wormsoft subscription, shared by every running consumer."""
from __future__ import annotations

import json
import time
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

PROFILE_KEY = "runtime:wormsoft:plan:v1"
HTTP_LIMITS_KEY = "runtime:wormsoft:http_limits:v1"
PROFILE_DB_KEY = "wormsoft_plan_v1"
PRICING_KEY = "runtime:wormsoft:pricing:v1"


class HttpLimits(BaseModel):
    rate_limit_requests: int = Field(gt=0, strict=True)
    rate_limit_seconds: int = Field(gt=0, strict=True)
    concurrent_requests: int = Field(gt=0, strict=True)


class WormsoftPlan(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    plan_id: str = Field(min_length=1, max_length=100)
    credit_limit: float = Field(gt=0)
    window_seconds: int = Field(ge=60, le=2592000)
    requests_per_minute: int = Field(ge=1, le=10000)
    http_limits: HttpLimits | None = Field(default=None, exclude=True)
    price_rub: float = Field(ge=0)
    period_days: int = Field(default=30, ge=0, le=366)
    revision: str = Field(default_factory=lambda: uuid4().hex)
    updated_at: float = Field(default_factory=time.time)
    source: str = "operator+provider_catalog"


async def load_wormsoft_plan(redis, settings, *, service_name="") -> WormsoftPlan | None:
    if not getattr(settings, "wormsoft_runtime_profile_enabled", False):
        return None
    raw = await redis.get(PROFILE_KEY)
    if not raw:
        raise RuntimeError("wormsoft runtime profile unavailable")
    profile = WormsoftPlan.model_validate_json(raw)
    # Отдельный ключ сохраняет совместимость с прежними читателями v1 (extra=forbid).
    raw_limits = await redis.get(HTTP_LIMITS_KEY)
    if raw_limits:
        entry = json.loads(raw_limits).get(profile.plan_id)
        if entry:
            profile.http_limits = HttpLimits.model_validate(entry)
    if service_name:
        await redis.set(f"runtime:wormsoft:observed:{service_name}", json.dumps({
            "revision": profile.revision, "observed_at": time.time(),
            "credit_limit": profile.credit_limit, "window_seconds": profile.window_seconds,
            "requests_per_minute": profile.requests_per_minute,
        }), ex=300)
    return profile


async def load_wormsoft_estimator(redis):
    from worker.wormsoft_credit_estimator import WormsoftCreditEstimator

    raw = await redis.get(PRICING_KEY)
    if not raw:
        raise RuntimeError("wormsoft runtime pricing unavailable")
    payload = json.loads(raw)
    if not payload.get("pricing"):
        raise RuntimeError("wormsoft runtime pricing empty")
    # Only published model IDs are accepted; never silently mix stale defaults.
    return WormsoftCreditEstimator(rates_by_model=payload["pricing"], include_defaults=False)
