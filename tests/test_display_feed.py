import json
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError


def test_identical_title_and_evidence_never_merge_across_workspaces():
    from mcp.tools.display_feed import _deduplicate_candidates

    record = {"kind": "emerging", "stage": "stable", "title": "Общий заголовок",
              "doc_ids": ["1", "2", "3", "4", "5"], "doc_count": 5, "source_count": 1}
    rows = _deduplicate_candidates([
        {**record, "id": "a", "workspace": "design", "cached_title_ru": "Заголовок"},
        {**record, "id": "b", "workspace": "auto_hmi"},
    ])
    assert len(rows) == 2
    assert rows[1]["merged_entity_ids"] == ["b"]
    assert not rows[1].get("cached_title_ru")


def test_research_card_uses_original_work_date_and_keeps_detection_separate():
    from mcp.tools.display_feed import _card
    row={'kind':'emerging','id':'research','workspace':'design','title':'Вопрос',
         'stage':'stable','doc_count':2,'source_count':1,'evidence_count':2,
         'created_at':datetime(2026,10,24,tzinfo=UTC),
         'first_original_at':datetime(2026,10,1,tzinfo=UTC),
         'first_evidence_at':datetime(2026,10,20,tzinfo=UTC)}
    card=_card(row)
    assert card['first_evidence_ts']==int(row['first_original_at'].timestamp())
    assert card['first_detected_ts']==int(row['created_at'].timestamp())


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
def test_same_claim_with_nested_evidence_merges_without_summing_counts():
    from mcp.tools.display_feed import _deduplicate_candidates

    rows = [
        {"kind": "emerging", "id": "big", "workspace": "auto_hmi", "title": "Nissan claim",
         "stage": "weak", "doc_ids": ["a", "b", "c", "d", "e", "f"], "source_ids": ["one", "two"],
         "doc_count": 6, "source_count": 2},
        {"kind": "emerging", "id": "small", "workspace": "auto_hmi", "title": "Nissan claim",
         "stage": "weak", "doc_ids": ["a", "b", "c", "d", "e"], "source_ids": ["one"],
         "doc_count": 5, "source_count": 1},
        {"kind": "emerging", "id": "other", "workspace": "auto_hmi", "title": "Different claim",
         "stage": "weak", "doc_ids": ["a", "b", "c"], "source_ids": ["one"],
         "doc_count": 3, "source_count": 1},
    ]
    result = _deduplicate_candidates(rows)
    assert [row["id"] for row in result] == ["big", "other"]
    assert result[0]["doc_count"] == 6
    assert result[0]["source_count"] == 2
    assert result[0]["merged_entity_ids"] == ["big", "small"]


@pytest.mark.unit
def test_same_title_without_shared_evidence_keeps_distinct_claims():
    from mcp.tools.display_feed import _deduplicate_candidates

    rows = [
        {"kind": "emerging", "id": "a", "workspace": "auto_hmi", "title": "Shared headline",
         "stage": "weak", "doc_ids": ["one", "two"], "source_ids": ["feed"],
         "doc_count": 2, "source_count": 1},
        {"kind": "emerging", "id": "b", "workspace": "auto_hmi", "title": "Shared headline",
         "stage": "weak", "doc_ids": ["three", "four"], "source_ids": ["feed"],
         "doc_count": 2, "source_count": 1},
    ]
    assert [row["id"] for row in _deduplicate_candidates(rows)] == ["a", "b"]


@pytest.mark.unit
def test_overlapping_source_sets_union_unique_counts_and_keep_strongest_stage():
    from mcp.tools.display_feed import _deduplicate_candidates

    shared = [str(i) for i in range(9)]
    rows = [
        {"kind": "emerging", "id": "weak", "workspace": "auto_hmi", "title": "Same claim",
         "stage": "weak", "doc_ids": shared + ["weak-only"], "source_ids": ["feed-a"],
         "doc_count": 10, "source_count": 1},
        {"kind": "trend", "id": "stable", "workspace": "auto_hmi", "title": "Same claim",
         "stage": "stable", "doc_ids": shared + ["stable-only"], "source_ids": ["feed-b"],
         "doc_count": 10, "source_count": 1},
    ]
    result = _deduplicate_candidates(rows)
    assert len(result) == 1
    assert result[0]["id"] == "stable"
    assert result[0]["stage"] == "stable"
    assert result[0]["doc_count"] == 11
    assert result[0]["source_count"] == 2
    assert result[0]["source_ids"] == ["feed-a", "feed-b"]
    assert result[0]["merged_entity_ids"] == ["stable", "weak"]


@pytest.mark.unit
def test_live_sized_nested_signal_sets_become_one_card():
    from mcp.tools.display_feed import _deduplicate_candidates

    rows = [
        {"kind": "emerging", "id": name, "workspace": "auto_hmi", "title": "Nissan claim",
         "stage": "weak", "doc_ids": list(range(size)), "source_ids": ["feed"],
         "doc_count": size, "source_count": 1}
        for name, size in [("new", 107), ("old", 55), ("older", 54)]
    ]
    result = _deduplicate_candidates(rows)
    assert len(result) == 1
    assert result[0]["doc_count"] == 107
    assert result[0]["merged_entity_ids"] == ["new", "old", "older"]


@pytest.mark.unit
def test_missing_source_ids_keeps_representative_count_instead_of_summing():
    from mcp.tools.display_feed import _deduplicate_candidates

    rows = [
        {"kind": "trend", "id": name, "workspace": "design", "title": "Same claim",
         "stage": "stable", "doc_ids": docs, "source_ids": None,
         "doc_count": len(docs), "source_count": sources}
        for name, docs, sources in [
            ("main", list(range(10)), 2),
            ("other", list(range(9)) + [10], 3),
        ]
    ]
    result = _deduplicate_candidates(rows)
    assert len(result) == 1
    assert result[0]["doc_count"] == 11
    assert result[0]["source_count"] == 3
    assert result[0]["source_ids"] is None


@pytest.mark.unit
def test_unknown_source_union_never_drops_known_member_count():
    from mcp.tools.display_feed import _deduplicate_candidates

    rows = [
        {"kind": "trend", "id": "stable", "workspace": "design", "title": "Same claim",
         "stage": "stable", "doc_ids": list(range(9)), "source_ids": None,
         "doc_count": 9, "source_count": 1},
        {"kind": "emerging", "id": "weak", "workspace": "design", "title": "Same claim",
         "stage": "weak", "doc_ids": list(range(10)), "source_ids": ["a", "b"],
         "doc_count": 10, "source_count": 2},
    ]
    merged = _deduplicate_candidates(rows)
    assert merged[0]["source_count"] == 2
    assert merged[0]["source_ids"] is None


@pytest.mark.unit
def test_merged_card_reuses_completed_translation_for_same_source_title():
    from mcp.tools.display_feed import _card, _deduplicate_candidates

    rows = [
        {"kind": "emerging", "id": "new", "workspace": "ai_trends", "title": "An English claim",
         "cached_title_ru": None, "title_ru": None, "stage": "weak",
         "doc_ids": list(range(10)), "source_ids": ["feed"], "doc_count": 10, "source_count": 1},
        {"kind": "emerging", "id": "old", "workspace": "ai_trends", "title": "An English claim",
         "cached_title_ru": "Готовый русский тезис", "title_ru": None, "stage": "weak",
         "doc_ids": list(range(9)), "source_ids": ["feed"], "doc_count": 9, "source_count": 1},
    ]
    merged = _deduplicate_candidates(rows)
    assert len(merged) == 1
    merged[0]["evidence_count"] = 10
    card = _card(merged[0])
    assert card["title"] == "Готовый русский тезис"
    assert card["translation_pending"] is False


@pytest.mark.unit
def test_complete_post_evidence_recovers_exact_source_union():
    from mcp.tools.display_feed import _attach_evidence

    merged = {"doc_ids": ["1", "2", "3", "4", "5", "6"], "source_count": 2,
              "source_ids": None, "merged_entity_ids": ["stable", "weak"]}
    complete = {"matched_doc_count": 6, "attributed_doc_count": 6,
                "evidence_source_ids": ["one", "two", "three"]}
    assert _attach_evidence(merged, complete)["source_count"] == 3
    assert set(_attach_evidence(merged, complete)["source_ids"]) == {"one", "two", "three"}

    missing = {**complete, "matched_doc_count": 5}
    assert _attach_evidence(merged, missing)["source_count"] == 2
    assert _attach_evidence(merged, missing)["source_ids"] is None


@pytest.mark.unit
def test_merged_first_detected_date_is_earliest_member():
    from mcp.tools.display_feed import _deduplicate_candidates

    older = datetime(2026, 8, 6, tzinfo=UTC)
    newer = datetime(2026, 10, 23, tzinfo=UTC)
    rows = [
        {"kind": "emerging", "id": "new", "workspace": "auto_hmi", "title": "Same claim",
         "stage": "weak", "doc_ids": list(range(10)), "source_ids": ["feed"],
         "doc_count": 10, "source_count": 1, "created_at": newer},
        {"kind": "emerging", "id": "old", "workspace": "auto_hmi", "title": "Same claim",
         "stage": "weak", "doc_ids": list(range(9)), "source_ids": ["feed"],
         "doc_count": 9, "source_count": 1, "created_at": older},
    ]
    assert _deduplicate_candidates(rows)[0]["created_at"] == older


@pytest.mark.unit
@pytest.mark.asyncio
async def test_paged_feed_uses_same_deduplicated_revision_and_total(monkeypatch):
    from mcp.tools import display_feed as feed

    candidates = [
        {"kind": "emerging", "id": name, "workspace": "auto_hmi", "title": title,
         "title_ru": None, "cached_title_ru": None, "summary": None,
         "stage": "weak", "doc_ids": docs, "source_ids": ["feed"],
         "doc_count": len(docs), "source_count": 1, "created_at": None}
        for name, title, docs in [
            ("big", "A headline", list(range(10))),
            ("small", "A headline", list(range(9))),
            ("other", "B headline", [100]),
        ]
    ]

    class Result:
        def __init__(self, value):
            self.value = value

        def mappings(self):
            return self

        def all(self):
            return self.value

    class Session:
        def __init__(self, _engine):
            self.calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            pass

        async def execute(self, _sql, _params=None):
            self.calls += 1
            if self.calls == 1:
                return Result(None)
            if self.calls == 2:
                return Result(candidates)
            return Result([{"idx": 0, "evidence_count": 1}])

    monkeypatch.setattr(feed, "AsyncSession", Session)
    monkeypatch.setattr(feed, "get_engine", lambda: object())
    first = await feed.get_display_feed(feed.DisplayFeedRequest(limit=1, offset=0))
    second = await feed.get_display_feed(feed.DisplayFeedRequest(limit=1, offset=1))
    assert first["total"] == second["total"] == 2
    assert first["source_revision"] == second["source_revision"]
    assert first["next_offset"] == 1
    assert second["next_offset"] is None
    assert [first["cards"][0]["id"], second["cards"][0]["id"]] == [
        "emerging:big", "emerging:other"
    ]


@pytest.mark.unit
def test_translation_queue_prioritizes_new_untranslated_titles():
    from scripts.backfill_display_titles import _PENDING

    assert "ORDER BY CASE WHEN a.title ~ '[А-Яа-яЁё]' THEN 1 ELSE 0 END" in _PENDING
    assert "CASE WHEN c.entity_id IS NULL THEN 0 ELSE 1 END" in _PENDING
    assert "a.created_at DESC" in _PENDING
    assert ":retry_failed OR c.attempted_at" in _PENDING


@pytest.mark.unit
def test_pending_english_title_is_explicit_on_the_display():
    from mcp.tools.display_feed import _card

    row = {"kind": "emerging", "id": "new", "workspace": "ai_trends",
           "title": "AI agents started playing", "title_ru": None, "cached_title_ru": None,
           "stage": "emerging", "doc_count": 1, "source_count": 1,
           "evidence_count": 1}
    card = _card(row)
    assert card["translation_pending"] is True
    assert card["title"] == "Переводится: AI agents started playing"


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
                return Result([
                    {
                        "kind": "emerging",
                        "id": str(i),
                        "workspace": "design",
                        "title": "English",
                        "title_ru": None,
                        "cached_title_ru": "Русский заголовок",
                        "summary": None,
                        "stage": "weak",
                        "doc_count": 2,
                        "source_count": 1,
                        "doc_ids": [str(i), "common"],
                        "source_ids": ["A"],
                        "created_at": None,
                    }
                    for i in range(5)
                ])
            return Result([{"idx": 0, "evidence_count": 2, "first_evidence_at": None,
                            "last_evidence_at": None, "source_name": "A",
                            "source_url": "https://example.org",
                            "post_content": "Источник сообщает о применении технологии."}])

    monkeypatch.setattr(feed, "AsyncSession", Session)
    monkeypatch.setattr(feed, "get_engine", lambda: object())
    result = await feed.get_display_feed(feed.DisplayFeedRequest(limit=1, offset=2))
    assert result["total"] == 5
    assert len(result["source_revision"]) == 32
    assert "REPEATABLE READ READ ONLY" in seen[0][0]
    assert "cache.source_title = candidates.title" in seen[1][0]
    assert result["next_offset"] == 3
    assert result["cards"][0]["title"] == "Русский заголовок"
    assert result["cards"][0]["evidence_count"] == 2
    assert result["cards"][0]["summary"].startswith("Из источника: Источник сообщает")
    page_rows = json.loads(seen[2][1]["page"])
    assert [row["doc_ids"] for row in page_rows] == [["2", "common"]]
    assert "signal_stage IN ('stable', 'emerging', 'weak')" in seen[1][0]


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
