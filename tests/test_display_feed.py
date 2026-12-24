from datetime import UTC, datetime

import pytest
from pydantic import ValidationError


@pytest.mark.unit
def test_feed_request_is_bounded_and_scoped():
    from mcp.tools.display_feed import DisplayFeedRequest

    assert DisplayFeedRequest().limit == 16
    for kwargs in (
        {"limit": 51},
        {"offset": -1},
        {"workspaces": ["disruption"]},
        {"workspaces": ["design", "design"]},
    ):
        with pytest.raises(ValidationError):
            DisplayFeedRequest(**kwargs)


@pytest.mark.unit
def test_card_keeps_full_title_and_true_evidence_total():
    from mcp.tools.display_feed import _card

    row = {
        "kind": "trend",
        "id": "abc",
        "workspace": "design",
        "title": "Long English title",
        "title_ru": "Длинный русский заголовок " * 10,
        "cached_title_ru": None,
        "summary": "<p>Суть   тренда</p>",
        "stage": "urgent",
        "doc_count": 3,
        "source_count": 2,
        "evidence_count": 12,
        "created_at": datetime(2026, 10, 1, tzinfo=UTC),
        "first_evidence_at": None,
        "last_evidence_at": None,
        "source_name": "Источник",
        "source_url": "https://example.org",
    }
    card = _card(row)
    assert card["id"] == "trend:abc"
    assert card["title"] == row["title_ru"].strip()
    assert card["evidence_count"] == 12
    assert card["summary"] == "Суть тренда"
    assert card["translation_pending"] is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_feed_returns_global_page_with_total(monkeypatch):
    from mcp.tools import display_feed as feed

    seen = []

    class Result:
        def __init__(self, value):
            self.value = value

        def one(self):
            return self.value

        def mappings(self):
            return self

        def all(self):
            return self.value

    class Session:
        def __init__(self, _engine):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            pass

        async def execute(self, sql, params=None):
            seen.append((str(sql), params))
            if len(seen) == 1:
                return Result(None)
            if len(seen) == 2:
                return Result({"total": 5, "source_revision": "abc123"})
            return Result(
                [
                    {
                        "kind": "emerging",
                        "id": "x",
                        "workspace": "design",
                        "title": "English",
                        "title_ru": None,
                        "cached_title_ru": "Русский заголовок",
                        "summary": None,
                        "post_content": "Источник сообщает о применении технологии.",
                        "stage": "weak",
                        "doc_count": 2,
                        "source_count": 1,
                        "evidence_count": 4,
                        "created_at": None,
                        "first_evidence_at": None,
                        "last_evidence_at": None,
                        "source_name": "A",
                        "source_url": "https://example.org",
                    }
                ]
            )

    monkeypatch.setattr(feed, "AsyncSession", Session)
    monkeypatch.setattr(feed, "get_engine", lambda: object())
    result = await feed.get_display_feed(feed.DisplayFeedRequest(limit=1, offset=2))
    assert result["total"] == 5
    assert result["source_revision"] == "abc123"
    assert "REPEATABLE READ READ ONLY" in seen[0][0]
    assert "row_to_json(snapshot)" in seen[1][0]
    assert "cache.source_title = candidates.title" in seen[1][0]
    assert result["next_offset"] == 3
    assert result["cards"][0]["title"] == "Русский заголовок"
    assert result["cards"][0]["evidence_count"] == 4
    assert result["cards"][0]["summary"].startswith("Из источника: Источник сообщает")
    assert seen[2][1]["limit"] == 1 and seen[2][1]["offset"] == 2
    assert "signal_stage IN ('stable', 'emerging', 'weak')" in seen[2][0]


@pytest.mark.unit
def test_background_translation_rejects_non_russian_and_keeps_full_text():
    from scripts.backfill_display_titles import _clean_translation

    assert _clean_translation("English only") is None
    assert _clean_translation("Незавершённый заголовок…") is None
    full = "Очень длинный заголовок " * 20
    assert _clean_translation(full) == full.strip()


@pytest.mark.unit
def test_generic_count_insight_uses_real_source_excerpt():
    from mcp.tools.display_feed import _card

    card = _card(
        {
            "kind": "trend",
            "id": "t",
            "workspace": "design",
            "title": "English",
            "title_ru": "Русский",
            "cached_title_ru": None,
            "summary": "5 материалов из 3 источников.",
            "post_content": "<p>Производитель показал новый интерфейс.</p>",
            "stage": "stable",
            "doc_count": 5,
            "source_count": 3,
            "evidence_count": 5,
            "created_at": None,
        }
    )
    assert card["summary"] == "Из источника: Производитель показал новый интерфейс."


@pytest.mark.unit
@pytest.mark.parametrize("reason", ["length", "content_filter", None, "tool_calls"])
def test_incomplete_translation_is_not_accepted(reason):
    from scripts.backfill_display_titles import _completed_translation
    from worker.llm_types import GigaChatResponse
    assert _completed_translation(GigaChatResponse(content="Русский заголовок", model="test", finish_reason=reason)) is None


@pytest.mark.unit
def test_completed_translation_is_accepted():
    from scripts.backfill_display_titles import _completed_translation
    from worker.llm_types import GigaChatResponse
    assert _completed_translation(GigaChatResponse(content="Русский заголовок", model="test", finish_reason="stop")) == "Русский заголовок"


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["stop", "length", "content_filter"])
async def test_gigachat_response_preserves_finish_reason(reason, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    from worker.gigachat_client import GigaChatClient
    from scripts.backfill_display_titles import _completed_translation

    raw = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="Русский заголовок"), finish_reason=reason)],
        model="test", usage=None,
    )
    client = GigaChatClient.__new__(GigaChatClient)
    client._runtime_mode = "custom"
    client._service_name = "mcp"
    monkeypatch.setattr(client, "refresh_runtime_overrides", AsyncMock())
    monkeypatch.setattr(client, "_resolve_chat_model", lambda **kwargs: "test")
    monkeypatch.setattr(client, "_session_id", lambda *args: None)
    monkeypatch.setattr(client, "_with_session_headers", lambda _: SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=AsyncMock(return_value=raw)))))
    monkeypatch.setattr(client, "_acquire_request_slot", AsyncMock())
    monkeypatch.setattr(client, "_release_request_slot", lambda: None)
    response = await client.chat(system="test", user="title", task="mcp_synthesis")
    assert response.finish_reason == reason
    assert bool(_completed_translation(response)) is (reason == "stop")
