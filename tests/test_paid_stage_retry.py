"""Проверка оплаты на изолированном Redis без обращения к поставщикам."""
import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests import test_wormsoft_credit_ledger
from worker.llm_types import GigaChatUsage
from worker.tasks.enrichment_task import EnrichmentTask
from worker.tasks.reindex_task import ReindexTask


redis = test_wormsoft_credit_ledger.redis


@pytest.mark.parametrize("album", [False, True])
async def test_vision_capacity_yields_to_next_event_without_repaying(redis, monkeypatch, album):
    import json
    from shared.redis_client import RedisClient
    from shared.wormsoft_http import CapacityWait
    from worker.tasks import vision_task as vision

    stream = f"test:vision:{uuid.uuid4().hex}"
    monkeypatch.setattr(vision, "STREAM_IN", stream)
    monkeypatch.setattr(vision, "paddle_ocr_upload", AsyncMock(return_value="текст"))
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    task = vision.VisionTask.__new__(vision.VisionTask)
    task.redis = RedisClient("redis://unused")
    task.redis.redis = redis
    task.settings = SimpleNamespace(paddleocr_url="http://unused", vision_claim_idle_ms=0)
    task._save_enrichment = AsyncMock()
    task._update_vision_status = AsyncMock()
    task._upsert_media_object = AsyncMock()
    task._download_from_s3 = AsyncMock(side_effect=lambda path: path.encode())
    paid = [{"labels": ["first"]}] if album else []
    task.gigachat = SimpleNamespace(vision=AsyncMock(side_effect=[
        *paid, CapacityWait("reserved"), CapacityWait("reserved"), {"labels": ["last"]},
    ]))
    data = {"post_id": uuid.uuid4().hex, "workspace_id": "design", "source_id": "s",
            "media_s3_keys": json.dumps(["first.jpg", "last.jpg"] if album else ["last.jpg"])}
    key = None
    try:
        await redis.xgroup_create(stream, vision.GROUP, id="0", mkstream=True)
        await redis.xadd(stream, data)
        await redis.xadd(stream, {**data, "post_id": "next", "vision_mode": "skip"})
        async def read():
            return (await task.redis.xreadgroup(stream, vision.GROUP, "test-reader", block_ms=10))[0]

        first_id, first_data = await read()
        await task.process_event(first_id, first_data)
        task._save_enrichment.assert_not_awaited()
        task._update_vision_status.assert_not_awaited()
        if album:
            # Redis успел перенести альбом, но клиент потерял ответ.
            task.settings.vision_max_delivery_count = 5
            await task._handle_failed_event(first_id, first_data, TimeoutError())
            assert await redis.xlen(stream) == 3
        await task.process_event(*await read())
        task._update_vision_status.assert_awaited_once_with("next", "skipped")
        pending = await task._reclaim_pending()
        retry = pending[0] if pending else await read()
        assert retry[1]["post_id"] == data["post_id"]
        if album:
            from shared.events.posts_vision_v1 import PostVisionEvent

            key = vision._progress_key(PostVisionEvent.model_validate(data), first_id)
            assert 0 < await redis.ttl(key) <= 7 * 86400
            with pytest.raises(RuntimeError, match="vision_progress_unavailable"):
                await task.process_event(retry[0], {**retry[1], "workspace_id": "auto_hmi"})
        monkeypatch.setattr(vision, "STREAM_POSTS_REINDEX", stream + ":out")
        await task.process_event(*retry)
        saved = task._save_enrichment.await_args.args[2]
        assert [i["labels"] for i in saved["items"]] == ([["first"]] if album else []) + [["last"]]
        assert saved["ocr_text"] == ("текст текст" if album else "текст")
        assert [c.args[0] for c in task.gigachat.vision.await_args_list] == (
            ([b"first.jpg"] if album else []) + [b"last.jpg"] * 3
        )
        assert (await redis.xpending(stream, vision.GROUP))["pending"] == 0
    finally:
        await redis.delete(stream, stream + ":out")
        if key is not None:
            await redis.delete(key)


class UpstreamFailure(Exception):
    status_code = 500


async def test_capacity_defer_has_only_one_successor_after_lost_reply(redis, monkeypatch):
    from worker import enrichment_stage
    from shared.redis_client import RedisClient

    stream = f"test:capacity:{uuid.uuid4().hex}"
    group = "test"
    client = RedisClient("redis://unused")
    client.redis = redis
    monkeypatch.setattr(enrichment_stage.asyncio, "sleep", AsyncMock())
    try:
        await redis.xgroup_create(stream, group, id="0", mkstream=True)
        data = {"post_id": "p", "workspace_id": "design", "delivery_count": "2"}
        mid = await redis.xadd(stream, data)
        await redis.xreadgroup(group, "test-reader", {stream: ">"})
        # Повтор того же вызова после потери ответа Redis.
        for _ in range(2):
            await enrichment_stage.defer_capacity(client, stream, group, mid, data)
        assert (await redis.xpending(stream, group))["pending"] == 0
        successors = await redis.xrange(stream, min=f"({mid}")
        assert [row for _, row in successors] == [{**data, "capacity_defer": "1"}]
    finally:
        await redis.delete(stream)


def _task(cls, redis):
    task = cls.__new__(cls)
    task.settings = SimpleNamespace(default_relevance_threshold=0.6, indexing_max_retries=5,
                                    gigachat_embeddings_model="unit-test", embeddings_provider="cloudru",
                                    llm_circuit_provider_quarantine_sec=300)
    task.redis = SimpleNamespace(redis=redis, xack=AsyncMock(), xadd=AsyncMock())
    task.relevance = SimpleNamespace(run=AsyncMock(return_value={
        "relevant": True, "score": .9, "category": "technology", "_usage": GigaChatUsage(3, 5),
    }))
    task.concept = SimpleNamespace(run=AsyncMock(return_value=[
        {"name": "sample", "weight": 4, "category": "technology"},
    ]), last_meta={"status": "ok", "usage": GigaChatUsage(4, 6)})
    task.valence = SimpleNamespace(run=AsyncMock(return_value={"valence": "positive", "signal_type": "growth"}))
    task.gigachat = SimpleNamespace(embed=AsyncMock(return_value=[0.1]))
    task.qdrant = SimpleNamespace(upsert_document=AsyncMock(), delete_document=AsyncMock())
    task.neo4j = SimpleNamespace(upsert_concepts=AsyncMock())
    task._get_workspace = AsyncMock(return_value={"name": "w", "categories": ["technology"]})
    task._get_source = AsyncMock(return_value={"id": "s"})
    task._validate_source_event = lambda *a: None
    task._save_post = AsyncMock(return_value=uuid.uuid4().hex)
    task._update_indexing_status = AsyncMock()
    task._update_post_enrichment = AsyncMock()
    task._update_post_tags = AsyncMock()
    task._save_enrichment = AsyncMock()
    task._mark_done = AsyncMock()
    return task


def _data():
    return {"workspace_id":"w","source_id":"s","external_id":"42",
            "content":"storage retry","has_media":False,"media_urls":[],"linked_urls":[]}


async def test_storage_redelivery_reuses_three_paid_stages(redis):
    task = _task(EnrichmentTask, redis)
    task._save_enrichment.side_effect = [RuntimeError("storage"), None, None, None]
    await task.process_event("1-0", _data())
    retry = task.redis.xadd.await_args.args[1]
    assert retry["retry_count"] == "1"
    await task.process_event("2-0", retry)
    assert task._update_indexing_status.await_args.args[1] == "done"
    assert task.relevance.run.await_count == task.valence.run.await_count == task.concept.run.await_count == 1


async def test_reindex_redelivery_only_buys_crawl_once(redis):
    task = _task(ReindexTask, redis)
    post_id = uuid.uuid4().hex
    task._fetch_bundle = AsyncMock(return_value={
        "post": {"id":post_id, "source_id":"s", "workspace_id":"w", "content":"x", "embedding_status":"done"},
        "enrichments": {"crawl":{"md_excerpt":"article"}},
    })
    task.qdrant.upsert_document.side_effect = [RuntimeError("storage"), None]
    await task.process_event("1-0", {"workspace_id":"w","post_id":post_id,"reason":"crawl"})
    await task.process_event("2-0", task.redis.xadd.await_args.args[1])
    task._mark_done.assert_awaited_once()
    task.concept.run.assert_awaited_once()


async def test_two_outages_do_not_repeat_text_or_consume_message_attempts(redis, monkeypatch):
    from worker import enrichment_stage
    sleep = AsyncMock()
    monkeypatch.setattr(enrichment_stage, "asyncio", SimpleNamespace(sleep=sleep))
    task = _task(EnrichmentTask, redis)
    task.gigachat._circuit_breaker = SimpleNamespace(reserve=AsyncMock(return_value=(False, "open")))
    task.gigachat.embed.side_effect = [UpstreamFailure(), RuntimeError("open"), UpstreamFailure(), [0.2]]
    await task.process_event("1-0", _data())
    assert task.relevance.run.await_count == task.valence.run.await_count == task.concept.run.await_count == 1
    assert [call.args[0] for call in sleep.await_args_list] == [301] * 3
    task.redis.xadd.assert_not_awaited()
    task.redis.xack.assert_awaited_once()
    assert task._update_indexing_status.await_args.args[1] == "done"


async def test_cancel_during_cloudru_wait_leaves_pel_and_cached_result(redis, monkeypatch):
    from worker import enrichment_stage
    monkeypatch.setattr(enrichment_stage, "asyncio", SimpleNamespace(sleep=AsyncMock(side_effect=asyncio.CancelledError)))
    task = _task(EnrichmentTask, redis)
    task.gigachat.embed.side_effect = [UpstreamFailure(), [0.2]]
    with pytest.raises(asyncio.CancelledError):
        await task.process_event("1-0", _data())
    task.redis.xack.assert_not_awaited()
    await task.process_event("1-0", _data())
    task.redis.xack.assert_awaited_once()
    assert task.relevance.run.await_count == task.valence.run.await_count == task.concept.run.await_count == 1


async def test_concurrent_delivery_and_changed_input(redis):
    from worker.enrichment_stage import UnresolvedStage, run_stage
    entered, finish = asyncio.Event(), asyncio.Event()
    async def generate(content):
        entered.set()
        await finish.wait()
        return [content]
    chain = SimpleNamespace(run=AsyncMock(side_effect=generate))
    post = uuid.uuid4().hex
    def run(ws="one", body="A"):
        return run_stage(redis, ws, post, "reindex", "concepts", chain, content=body)
    owner = asyncio.create_task(run())
    await entered.wait()
    with pytest.raises(UnresolvedStage):
        await run()
    finish.set()
    assert await owner == await run()
    await run(ws="two")
    await run(body="B")
    assert chain.run.await_count == 3


async def test_uncertain_polza_cannot_escalate_or_repeat_on_delivery(redis, monkeypatch):
    from tests import test_llm_router_client as mocks
    from worker.enrichment_stage import UnknownStage, run_stage
    from worker.llm_router_client import LLMRouterClient
    monkeypatch.setattr("worker.llm_router_client.get_settings", mocks._settings)
    mocks._install_dynamic_openrouter(monkeypatch)
    polza = mocks._FakePolzaText(raise_error=True)
    giga = mocks._FakeGiga()
    client = LLMRouterClient(
        redis=mocks._FakeRedis(), gigachat_client=giga, wormsoft_client=mocks._FakeWormsoft(available=False),
        openrouter_client=mocks._FakeOpenRouter(), polza_client=mocks._FakePolza(available=False),
        openrouter_text_client=mocks._FakeOpenRouterText(raise_error=True), polza_text_client=polza,
        openrouter_guard=mocks._FakeGuard((True, "ok")), openrouter_text_guard=mocks._FakeGuard((True, "ok")),
    )
    async def run(content):
        for _ in range(2):
            with pytest.raises(UnknownStage):
                await client.chat(system="s", user=content, task="relevance")
        return {"relevant": False}
    post = uuid.uuid4().hex
    for _ in range(2):
        with pytest.raises(UnknownStage):
            await run_stage(redis, "w", post, "enrichment", "relevance", SimpleNamespace(run=run), content="x")
    assert len(polza.calls) == 1 and not giga.calls


async def test_no_expiration_before_ack_even_after_storage_failure(redis):
    from worker.enrichment_stage import scope
    task = _task(EnrichmentTask, redis)
    keys = []
    async def paid(**kwargs):
        keys.append("frontier:enrichment:v1:" + scope.get().operation)
        return {"relevant": True, "score": .9, "category": "technology"}
    task.relevance.run.side_effect = paid
    task.qdrant.upsert_document.side_effect = [RuntimeError("storage"), None]
    await task.process_event("1-0", _data())
    assert len(keys) == 1 and await redis.ttl(keys[0]) == -1
    async def ack(*args):
        assert await redis.ttl(keys[0]) == -1
    task.redis.xack.side_effect = ack
    await task.process_event("2-0", task.redis.xadd.await_args.args[1])
    assert task._update_indexing_status.await_args.args[1] == "done"
    assert len(keys) == 1 and 0 < await redis.ttl(keys[0]) <= 86400


@pytest.mark.parametrize("body", ["no object", '{"concepts":[]}'])
async def test_bad_crawl_answers_are_terminal_even_on_redelivery(redis, body):
    from worker.chains.concept_chain import ConceptChain
    from worker.gigachat_client import GigaChatResponse

    task = _task(ReindexTask, redis)
    post_id = uuid.uuid4().hex
    task._fetch_bundle = AsyncMock(return_value={
        "post": {"id": post_id, "source_id": "s", "workspace_id": "w",
                 "content": "original", "embedding_status": "done"},
        "enrichments": {"crawl": {"md_excerpt": "article"}},
    })
    task._mark_error = AsyncMock()
    client = SimpleNamespace(
        chat=AsyncMock(return_value=GigaChatResponse(content=body, model="test")),
        budget_text=AsyncMock(return_value=SimpleNamespace(text="article", truncated=False)),
    )
    task.concept = ConceptChain(client)
    data = {"workspace_id": "w", "post_id": post_id, "reason": "crawl"}
    for msg_id in ("1-0", "2-0"):
        await task.process_event(msg_id, data)
        assert client.chat.await_count == 2
        task.redis.xadd.assert_not_awaited()
        task._mark_error.assert_awaited_with(post_id, "w", "invalid_response concepts")
        task.gigachat.embed.assert_not_awaited()
        task.qdrant.upsert_document.assert_not_awaited()
        task.neo4j.upsert_concepts.assert_not_awaited()
    assert task.redis.xack.await_count == 2


async def test_failure_before_concept_dispatch_can_retry(redis):
    from worker.chains.concept_chain import ConceptChain
    from worker.enrichment_stage import run_stage

    client = SimpleNamespace(
        chat=AsyncMock(side_effect=RuntimeError("unavailable before dispatch")),
        budget_text=AsyncMock(return_value=SimpleNamespace(text="article", truncated=False)),
    )
    chain = ConceptChain(client)
    post_id = uuid.uuid4().hex
    for _ in range(2):
        with pytest.raises(RuntimeError, match="failed_stage concepts"):
            await run_stage(redis, "w", post_id, "reindex", "concepts", chain, content="article")
    assert client.chat.await_count == 4
