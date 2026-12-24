"""Бюджет на один URL в crawl4ai.

22.09.2026 краулер повис внутри enrich_url и 40 часов не читал stream:posts:crawl:
процесс жив, рестартов ноль, лог пуст. Тесты держат два свойства фикса:
зависший URL не останавливает событие, а заклинивший page.close не вешает
саму отмену.
"""
import asyncio
import importlib.util
import sys
from pathlib import Path
from unittest import mock

import pytest

pytest.importorskip("playwright")
pytest.importorskip("sqlalchemy")
pytest.importorskip("aiohttp")
pytest.importorskip("bs4")

_ROOT = Path(__file__).resolve().parents[1] / "crawl4ai"


def _load(name: str, filename: str, extra_modules: dict | None = None):
    # Пакет `crawl4ai` в conftest целиком подменён MagicMock (tests/stub_policy.py),
    # и заглушка не пакет: обычный импорт подмодуля падает. Грузим модуль по пути
    # под своим именем, а `crawl4ai.enrichment_engine` для сервиса подкладываем
    # в sys.modules только на время загрузки.
    spec = importlib.util.spec_from_file_location(name, _ROOT / filename)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.dict(sys.modules, extra_modules or {}):
        spec.loader.exec_module(module)
    return module


enrichment_engine = _load("_c4_engine_under_test", "enrichment_engine.py")
crawl4ai_service = _load(
    "_c4_service_under_test",
    "crawl4ai_service.py",
    {"crawl4ai.enrichment_engine": enrichment_engine},
)


class _FakeRedis:
    def __init__(self):
        self.acked: list[str] = []
        self.added: list[str] = []

    async def xack(self, stream, group, msg_id):
        self.acked.append(msg_id)

    async def xadd(self, stream, data):
        self.added.append(stream)


class _HangingEngine:
    def __init__(self):
        self.calls: list[str] = []
        self.resets = 0

    async def enrich_url(self, url, workspace_id, post_id):
        self.calls.append(url)
        if "hang" in url:
            await asyncio.Event().wait()  # никогда не вернётся
        return None

    async def reset_browser(self):
        self.resets += 1


def _service(engine) -> crawl4ai_service.Crawl4AIService:
    svc = crawl4ai_service.Crawl4AIService.__new__(crawl4ai_service.Crawl4AIService)
    svc.redis = _FakeRedis()
    svc.engine = engine
    return svc


def test_hanging_url_does_not_block_the_event(monkeypatch):
    monkeypatch.setattr(crawl4ai_service, "URL_BUDGET_SEC", 0.05)
    engine = _HangingEngine()
    svc = _service(engine)
    data = {"post_id": "p1", "urls": '["https://a.example/hang", "https://b.example/ok"]'}

    asyncio.run(asyncio.wait_for(svc.process_event("1-0", data), timeout=5))

    assert engine.calls == ["https://a.example/hang", "https://b.example/ok"]
    assert engine.resets == 1
    assert svc.redis.acked == ["1-0"]


class _StuckPage:
    async def goto(self, url, **kw):
        await asyncio.Event().wait()

    async def close(self):
        await asyncio.Event().wait()


class _Context:
    async def new_page(self):
        return _StuckPage()


def test_stuck_page_close_does_not_hang_cancellation(monkeypatch):
    monkeypatch.setattr(enrichment_engine, "BROWSER_CLOSE_TIMEOUT", 0.05)
    engine = enrichment_engine.EnrichmentEngine.__new__(enrichment_engine.EnrichmentEngine)

    async def _ctx():
        return _Context()

    engine._browser_pages = 0
    engine._ensure_browser_context = _ctx

    async def run():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(engine._browser_fetch("https://x.example"), timeout=0.05)

    asyncio.run(asyncio.wait_for(run(), timeout=5))


class _StuckCloser:
    async def close(self):
        await asyncio.Event().wait()

    async def stop(self):
        await asyncio.Event().wait()


def test_reset_browser_drops_references_even_if_close_hangs(monkeypatch):
    monkeypatch.setattr(enrichment_engine, "BROWSER_CLOSE_TIMEOUT", 0.05)
    engine = enrichment_engine.EnrichmentEngine.__new__(enrichment_engine.EnrichmentEngine)
    engine._browser_context = _StuckCloser()
    engine._browser = _StuckCloser()
    engine._playwright = _StuckCloser()

    asyncio.run(asyncio.wait_for(engine.reset_browser(), timeout=5))

    assert engine._browser_context is None
    assert engine._browser is None
    assert engine._playwright is None


@pytest.mark.parametrize("same_url", [True, False])
async def test_cached_crawl_never_returns_another_workspaces_object(monkeypatch, same_url):
    cache = {}

    class Redis:
        async def get(self, key):
            return cache.get(key)

        async def setex(self, key, ttl, value):
            cache[key] = value

    async def upload(workspace, url_hash, content, extension, content_type):
        return f"{workspace}/{url_hash}{extension}"

    monkeypatch.setattr(enrichment_engine, "_make_s3", lambda _: (None, None))
    engine = enrichment_engine.EnrichmentEngine(Redis(), None)
    engine._should_use_browser = mock.AsyncMock(return_value=True)
    engine._browser_fetch = mock.AsyncMock(return_value=(200, b"<html><title>Report</title><body>Article</body></html>"))
    engine._upload_to_s3 = upload
    url = "https://example.org/Case"
    other = url if same_url else "https://example.org/mirror"
    first = await engine.enrich_url(url, "design", "post1")
    second = await engine.enrich_url(other, "auto_hmi", "post2")
    assert first["html_s3_key"].startswith("design/")
    assert second["html_s3_key"].startswith("auto_hmi/")
    assert second["url"] == other
    assert second == await engine.enrich_url(other, "auto_hmi", "post2")
    assert engine._browser_fetch.await_count == 2


def test_url_hash_preserves_case_in_paths_and_query_values():
    engine = enrichment_engine.EnrichmentEngine.__new__(enrichment_engine.EnrichmentEngine)
    assert engine._url_hash("https://x.example/A") != engine._url_hash("https://x.example/a")
    assert engine._url_hash("https://x.example/?id=A") != engine._url_hash("https://x.example/?id=a")


async def test_consumer_refills_slots_while_one_post_is_slow(monkeypatch):
    svc = _service(None)
    svc.setup = mock.AsyncMock()
    monkeypatch.setattr(crawl4ai_service, "cleanup_dead_consumers", mock.AsyncMock())
    waiting = asyncio.Event()
    finished = asyncio.Event()
    pending = [(str(i), {"post_id": str(i)}) for i in range(7)]
    running, complete = set(), []

    async def read(*args, count, **kw):
        if not pending:
            await waiting.wait()
        batch = pending[:count]
        del pending[:count]
        return batch

    async def work(mid, data):
        running.add(mid)
        assert len(running) <= 3
        try:
            if mid == "0":
                await waiting.wait()
            elif mid == "1":
                raise RuntimeError("db unavailable")
            else:
                complete.append(mid)
                if len(complete) == 5:
                    finished.set()
        finally:
            running.remove(mid)

    svc.redis.xreadgroup = read
    svc.redis.xautoclaim = mock.AsyncMock(return_value=("0-0", []))
    svc.process_event = work
    loop = asyncio.create_task(svc.run_loop())
    try:
        await asyncio.wait_for(finished.wait(), 2)
        assert set(complete) == {"2", "3", "4", "5", "6"}
        assert "0" in running
    finally:
        loop.cancel()
        await asyncio.gather(loop, return_exceptions=True)
    assert not running
    assert not svc.redis.acked


async def test_browser_rotation_waits_for_other_pages(monkeypatch):
    monkeypatch.setattr(enrichment_engine, "_make_s3", lambda _: (None, None))
    monkeypatch.setattr(enrichment_engine, "MAX_BROWSER_PAGES_PER_CONTEXT", 2)
    engine = enrichment_engine.EnrichmentEngine(None, None)
    context = object()
    engine._ensure_browser_context = mock.AsyncMock(return_value=context)
    closed = []

    async def reset():
        closed.append(True)
        engine._browser_pages = 0

    engine._close_browser = reset
    async with engine._page_slot() as first:
        async with engine._page_slot() as second:
            assert first is second is context
        async def third():
            async with engine._page_slot():
                assert closed == [True]
        task = asyncio.create_task(third())
        await asyncio.sleep(0)
        assert not closed and not task.done()
    await asyncio.wait_for(task, 1)


async def test_cache_hit_does_not_consume_host_request_limit(monkeypatch):
    monkeypatch.setattr(enrichment_engine, "_make_s3", lambda _: (None, None))
    engine = enrichment_engine.EnrichmentEngine(None, None)
    engine._cache_get = mock.AsyncMock(return_value={"url": "cached"})
    engine._check_rate_limit = mock.AsyncMock(return_value=False)
    assert await engine.enrich_url("https://example.org/a", "design", "a") == {"url": "cached"}
    engine._check_rate_limit.assert_not_called()


async def test_http_failure_does_not_wait_for_render_and_always_closes(monkeypatch):
    monkeypatch.setattr(enrichment_engine, "_make_s3", lambda _: (None, None))
    engine = enrichment_engine.EnrichmentEngine(None, None)
    page = mock.AsyncMock()
    page.goto.return_value.status = 403
    context = mock.AsyncMock()
    context.new_page.return_value = page
    assert await engine._fetch_page(context, "https://example.org/a") == (403, b"")
    page.wait_for_timeout.assert_not_awaited()
    page.close.assert_awaited_once()


async def test_duplicate_delivery_and_same_post_are_serialized(monkeypatch):
    svc = _service(None)
    svc.setup = mock.AsyncMock()
    monkeypatch.setattr(crawl4ai_service, "cleanup_dead_consumers", mock.AsyncMock())
    calls = []
    gate = asyncio.Event()
    finished = asyncio.Event()
    data = {"post_id": "shared", "workspace_id": "design"}
    svc.redis.xautoclaim = mock.AsyncMock(return_value=("0-0", [("a", data)]))
    first = True

    async def read(*args, **kwargs):
        nonlocal first
        if first:
            first = False
            return [("a", data), ("b", data)]
        await finished.wait()
        await asyncio.Event().wait()

    async def work(mid, payload):
        calls.append(mid)
        if mid == "a":
            await gate.wait()
        else:
            finished.set()

    svc.redis.xreadgroup = read
    svc.process_event = work
    loop = asyncio.create_task(svc.run_loop())
    try:
        await asyncio.sleep(.01)
        assert calls == ["a"]
        gate.set()
        await asyncio.wait_for(finished.wait(), 1)
        assert calls == ["a", "b"]
    finally:
        loop.cancel()
        await asyncio.gather(loop, return_exceptions=True)
