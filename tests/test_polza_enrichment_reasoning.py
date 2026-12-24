"""Реальная сериализация через SDK с изолированным HTTP-транспортом."""
import hashlib
import json
import logging

import httpx
import pytest
from openai import AsyncOpenAI

from worker.openai_compat_text_client import OpenAICompatTextClient
from worker.polza_text_client import PolzaTextClient


GEMMA = "google/gemma-4-31b-it"


async def send(task, model=GEMMA, *, default="other", provider="polza", reasoning=0):
    bodies = []

    def respond(request):
        body = json.loads(request.content)
        bodies.append(body)
        usage = {"prompt_tokens": 23, "completion_tokens": 19, "total_tokens": 42}
        if reasoning is not None:
            usage["completion_tokens_details"] = {"reasoning_tokens": reasoning}
        return httpx.Response(200, json={
            "id": "test-generation", "model": body["model"], "usage": usage,
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant", "content": '{"reasoning":"объяснение"}'}}],
        })

    client = object.__new__(PolzaTextClient if provider == "polza" else OpenAICompatTextClient)
    OpenAICompatTextClient.__init__(client, base_url="https://test.invalid/v1", api_key="fixture",
                                    default_model=default)
    client.provider_name = provider
    await client.close()
    client._client = AsyncOpenAI(api_key="fixture", base_url="https://test.invalid/v1",
                                 http_client=httpx.AsyncClient(transport=httpx.MockTransport(respond)))
    try:
        result = await client.chat("sys", "example", task=task, model_override=model, max_tokens=1024)
        assert json.loads(result.content)["reasoning"] == "объяснение"
        assert len(bodies) == 1
        return bodies[0]
    finally:
        await client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("task", ["relevance", "concepts", "valence", "relevance_concepts"])
@pytest.mark.parametrize("override", [True, False])
async def test_exact_gemma_enrichment_on_wire(task, override):
    body = await send(task, GEMMA if override else None, default="other" if override else GEMMA)
    assert body == {
        "model": GEMMA, "reasoning": {"effort": "none"}, "temperature": .1, "max_tokens": 1024,
        "messages": [{"role": "system", "content": "sys"}, {"role": "user", "content": "example"}],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("provider,task,model", [
    ("polza", "chat", GEMMA), ("polza", "mcp_synthesis", GEMMA), ("polza", "vision", GEMMA),
    ("polza", "claim_verification", GEMMA), ("openrouter", "relevance", GEMMA),
    ("polza", "concepts", "google/gemma-4-26b-a4b-it"),
    ("polza", "valence", "qwen/qwen3-30b-a3b-instruct-2507"),
    ("polza", "relevance", GEMMA + "@reasoning_effort=high"),
])
async def test_non_target_unchanged(provider, task, model):
    body = await send(task, model, provider=provider, default=GEMMA)
    assert body["model"] == model
    assert set(body) == {"model", "temperature", "max_tokens", "messages"}


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, 0, 7])
async def test_observe_missing_zero_and_nonzero_separately(caplog, value):
    with caplog.at_level(logging.INFO, logger="worker.openai_compat_text_client"):
        await send("concepts", reasoning=value)
    lines = [r.message for r in caplog.records if "polza_enrichment_reasoning" in r.message]
    assert len(lines) == 1
    assert f"reasoning_tokens={value if value is not None else 'unknown'}" in lines[0]
    assert hashlib.sha256(b"test-generation").hexdigest() in lines[0]
    assert "example" not in lines[0] and "test-generation" not in lines[0]
