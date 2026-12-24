import json
from types import SimpleNamespace

import pytest

from shared import wormsoft_plan as plans


class MemoryRedis:
    def __init__(self):
        self.values = {}

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, **kwargs):
        self.values[key] = value


@pytest.mark.asyncio
async def test_existing_consumers_observe_new_plan_revision_without_restart():
    redis = MemoryRedis()
    settings = SimpleNamespace(wormsoft_runtime_profile_enabled=True)
    for amount, seconds, revision in [(3000000, 14400, 'old'), (500000, 18000, 'new')]:
        profile = plans.WormsoftPlan(plan_id='simple', credit_limit=amount,
            window_seconds=seconds, requests_per_minute=60, price_rub=2000, revision=revision)
        redis.values[plans.PROFILE_KEY] = profile.model_dump_json()
        for service in ['worker', 'admin', 'mcp']:
            loaded = await plans.load_wormsoft_plan(redis, settings, service_name=service)
            assert (loaded.credit_limit, loaded.window_seconds, loaded.revision) == (amount, seconds, revision)


@pytest.mark.asyncio
async def test_missing_profile_never_falls_back_to_old_env_limits():
    with pytest.raises(RuntimeError, match='profile'):
        await plans.load_wormsoft_plan(MemoryRedis(), SimpleNamespace(wormsoft_runtime_profile_enabled=True))


@pytest.mark.parametrize('changes', [dict(credit_limit=0), dict(credit_limit=float('nan')),
    dict(window_seconds=2678400), dict(requests_per_minute=0), dict(price_rub=-1)])
def test_invalid_profile_rejected(changes):
    values = dict(plan_id='simple', credit_limit=500000, window_seconds=18000,
                  requests_per_minute=60, price_rub=2000)
    values.update(changes)
    with pytest.raises(ValueError):
        plans.WormsoftPlan(**values)


@pytest.mark.asyncio
async def test_pricing_refresh_changes_new_estimates_only():
    redis = MemoryRedis()
    redis.values[plans.PRICING_KEY] = json.dumps({'fetched_at': 123, 'pricing': {'google/gemma4:31b': {'input': .004, 'output': .05, 'cache': .0005}}})
    estimator = await plans.load_wormsoft_estimator(redis)
    result = estimator.estimate(requested_model='google/gemma4:31b', prompt_tokens=100, completion_tokens=10, cached_prompt_tokens=0)
    assert result.total_credits == pytest.approx(.9)
