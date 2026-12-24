"""An article's publication date must not be replaced by an Atom update date."""

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from ingest.sources.rss_source import RSSSource


ARTICLE_URL = "https://www.figma.com/blog/example/"
UPDATED = "2026-10-20T08:00:00Z"


def _source() -> RSSSource:
    source = RSSSource(
        source_id="design_rss_figma_blog",
        workspace_id="design",
        config={
            "source_type": "rss",
            "url": "https://www.figma.com/blog/feed/atom.xml",
            "parse": {
                "full_content": True,
                "article_date_selector": "main time[datetime]",
                "article_date_format": "%B %d, %Y",
            },
        },
        redis=MagicMock(),
    )
    source.fetch_index = AsyncMock(
        return_value=[
            {
                "id": "figma-example",
                "title": "Example article",
                "link": ARTICLE_URL,
                "summary": "A useful design article",
                "updated": UPDATED,
                "updated_parsed": (2026, 10, 20, 8, 0, 0, 1, 293, 0),
            }
        ]
    )
    return source


def _article_response(monkeypatch, html: str):
    class Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    get = AsyncMock(
        return_value=httpx.Response(
            200,
            text=html,
            request=httpx.Request("GET", ARTICLE_URL),
        )
    )
    monkeypatch.setattr("ingest.sources.base.build_httpx_client", lambda **_kwargs: Client())
    monkeypatch.setattr("ingest.sources.base.http_get_with_retries", get)
    return get


@pytest.mark.asyncio
async def test_article_datetime_overrides_atom_updated_in_one_hydration_request(monkeypatch):
    get = _article_response(
        monkeypatch,
        '<main><time datetime="October 15, 2026">October 15</time>'
        '<h1>Example article</h1><p>Full article content.</p></main>',
    )

    events = await _source().fetch()

    assert len(events) == 1
    assert events[0].published_at == datetime(2026, 10, 15, tzinfo=UTC)
    assert events[0].content == "Full article content."
    assert events[0].extra["published_date_source"] == "article_datetime"
    assert get.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "time_html, expected_source",
    [
        ("", "article_date_missing"),
        ('<time datetime="not a date">unknown</time>', "article_date_invalid"),
        ('<time datetime="2099-01-01">future</time>', "article_date_future"),
    ],
)
async def test_missing_bad_or_future_article_date_never_uses_atom_updated(
    monkeypatch, time_html, expected_source
):
    _article_response(
        monkeypatch,
        f"<main>{time_html}<h1>Example article</h1><p>Full article content.</p></main>",
    )

    with pytest.raises(RuntimeError, match=expected_source):
        await _source().fetch()


@pytest.mark.asyncio
async def test_hydration_failure_aborts_before_emitting_atom_updated(monkeypatch):
    monkeypatch.setattr(
        "ingest.sources.base.fetch_url_content",
        AsyncMock(side_effect=RuntimeError("timeout")),
    )

    with pytest.raises(RuntimeError, match="hydration_failed"):
        await _source().fetch()


@pytest.mark.asyncio
async def test_failed_first_poll_retries_same_guid_and_emits_article_date(monkeypatch):
    source = _source()
    source.redis.xadd = AsyncMock(return_value="stream-id")
    source.runtime_store = MagicMock(
        load_checkpoint=AsyncMock(return_value={}),
        start_run=AsyncMock(side_effect=["first", "second"]),
        finish_run=AsyncMock(),
        upsert_checkpoint=AsyncMock(),
    )

    class Client:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    good_response = httpx.Response(
        200,
        text='<main><time datetime="October 15, 2026"></time><p>Full article.</p></main>',
        request=httpx.Request("GET", ARTICLE_URL),
    )
    get = AsyncMock(side_effect=[RuntimeError("timeout"), good_response])
    monkeypatch.setattr("ingest.sources.base.build_httpx_client", lambda **_kwargs: Client())
    monkeypatch.setattr("ingest.sources.base.http_get_with_retries", get)

    assert await source.run() == 0
    assert source.redis.xadd.await_count == 0
    assert source._checkpoint_updates.get("cursor_json") is None

    assert await source.run() == 1
    assert source.redis.xadd.await_count == 1
    assert get.await_count == 2
    assert source._checkpoint_updates["cursor_json"]["seen_external_ids"] == ["figma-example"]
    assert source.runtime_store.finish_run.await_args_list[0].kwargs["status"] == "error"
    assert source.runtime_store.finish_run.await_args_list[1].kwargs["status"] == "success"


@pytest.mark.asyncio
async def test_unconfigured_rss_keeps_existing_updated_fallback(monkeypatch):
    source = _source()
    source.config["parse"].pop("article_date_selector")
    source.config["parse"].pop("article_date_format")
    monkeypatch.setattr(
        "ingest.sources.base.fetch_url_content",
        AsyncMock(return_value={"content": "Full article content."}),
    )

    events = await source.fetch()

    assert events[0].published_at == datetime(2026, 10, 20, 8, tzinfo=UTC)
    assert "published_date_source" not in events[0].extra
