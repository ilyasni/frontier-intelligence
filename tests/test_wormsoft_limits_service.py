from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from admin.backend.services import wormsoft_limits
from admin.backend.services.wormsoft_limits import _normalize_plans, _normalize_pricing


def test_normalize_plans_sorts_by_price() -> None:
    plans = _normalize_plans(
        {
            "simple": {"amount": 500000, "seconds": 18000, "price": 1500, "periodDays": 30},
            "free": {"amount": 20000, "seconds": 36000, "price": 0, "periodDays": 30},
        }
    )

    assert [item["id"] for item in plans] == ["free", "simple"]
    assert plans[0]["window_hours"] == 10.0
    assert plans[1]["amount"] == 500000


def test_normalize_pricing_keeps_supported_kinds() -> None:
    pricing = _normalize_pricing(
        {
            "wormsoft/agent/medium": {"input": 0.03, "output": 1, "cache": 0.00005},
            "broken": [],
        }
    )

    assert pricing == {
        "wormsoft/agent/medium": {"input": 0.03, "output": 1.0, "cache": 0.00005}
    }


@pytest.mark.asyncio
async def test_runtime_prices_come_from_public_catalog(monkeypatch):
    pricing = {"wormsoft/vision/low": {"input": 0.005, "output": 0.0055, "cache": 0.001}}

    def respond(request):
        if request.url.path == "/api/user-connector/subscription-limits":
            assert "authorization" in request.headers
            return httpx.Response(200, json={"simple": {"amount": 500000}})
        assert request.url.path == "/api/public/pricing"
        assert "authorization" not in request.headers
        return httpx.Response(200, json=pricing)

    client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    monkeypatch.setattr(wormsoft_limits.httpx, "AsyncClient", lambda **kwargs: client)
    monkeypatch.setattr(wormsoft_limits, "get_settings", lambda: SimpleNamespace(
        wormsoft_api_base="https://provider.test/api/gpt", wormsoft_api_key="test-only"))
    store = AsyncMock()
    monkeypatch.setattr(wormsoft_limits, "_store_snapshot", store)
    monkeypatch.setattr(wormsoft_limits, "set_wormsoft_limits_snapshot", lambda *args: None)

    snapshot = await wormsoft_limits.fetch_wormsoft_limits()

    assert snapshot["status"] == "ok"
    assert snapshot["pricing"] == pricing
    store.assert_awaited_once_with(snapshot)
