import os
from types import SimpleNamespace
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from tests import test_wormsoft_credit_ledger
from shared.wormsoft_plan import WormsoftPlan
from admin.backend.services import wormsoft_plan as service


redis = test_wormsoft_credit_ledger.redis


def catalog():
    return {'status': 'ok', 'plans': [{'id': 'simple', 'amount': 500000, 'seconds': 18000, 'price': 2000, 'period_days': 30}]}


def test_catalog_controls_amount_window_and_price_but_not_account_selection():
    profile = service.plan_from_catalog(catalog(), 'simple', 60)
    assert (profile.credit_limit, profile.window_seconds, profile.price_rub) == (500000, 18000, 2000)
    with pytest.raises(ValueError):
        service.plan_from_catalog({**catalog(), 'stale': True}, 'simple', 60)
    with pytest.raises(ValueError):
        service.plan_from_catalog(catalog(), 'absent', 60)


@pytest.mark.asyncio
async def test_database_save_conflict_restore_and_selected_catalog_refresh(redis, monkeypatch):
    url = os.getenv("WORMSOFT_LEDGER_TEST_DATABASE_URL")
    if not url:
        pytest.skip("WORMSOFT_LEDGER_TEST_DATABASE_URL is not set")
    engine = create_async_engine(url)
    key = 'test_wormsoft_' + uuid.uuid4().hex
    monkeypatch.setattr(service, 'get_engine', lambda: engine)
    monkeypatch.setattr(service, 'get_client', lambda: redis)
    monkeypatch.setattr(service, 'get_settings', lambda: SimpleNamespace(wormsoft_runtime_profile_enabled=True))
    monkeypatch.setattr(service, 'PROFILE_DB_KEY', key)
    monkeypatch.setattr(service, 'PROFILE_KEY', key)
    async with engine.begin() as conn:
        await conn.execute(text('CREATE TABLE IF NOT EXISTS admin_runtime_settings(key TEXT PRIMARY KEY,value JSONB NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())'))
    try:
        first = service.plan_from_catalog(catalog(), 'simple', 60)
        assert (await service.save_plan(first, None)).revision == first.revision
        second = first.model_copy(update={'credit_limit': 3000000, 'window_seconds': 14400, 'revision': 'second'})
        await service.save_plan(second, first.revision)
        with pytest.raises(ValueError, match='изменён'):
            await service.save_plan(first, first.revision)
        await redis.delete(key)
        assert (await service.publish_current_plan()).revision == 'second'
        assert WormsoftPlan.model_validate_json(await redis.get(key)).credit_limit == 3000000
        await service.sync_selected_catalog(catalog())
        refreshed = WormsoftPlan.model_validate_json(await redis.get(key))
        assert refreshed.credit_limit == 500000 and refreshed.window_seconds == 18000
        assert refreshed.plan_id == 'simple' and refreshed.requests_per_minute == 60
    finally:
        async with engine.begin() as conn:
            await conn.execute(text('DELETE FROM admin_runtime_settings WHERE key=:key'), {'key': key})
        await engine.dispose()
        await redis.delete(key)
