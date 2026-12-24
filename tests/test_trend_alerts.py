from types import SimpleNamespace

import pytest

from admin.backend.services import trend_alerts


def _settings(**overrides):
    values = {
        "trend_alert_min_doc_count": 5,
        "trend_alert_window_hours": 48,
        "trend_alert_min_source_count": 3,
        "trend_alert_min_signal_score": 0.8,
        "trend_alert_change_point_min_signal_score": 0.74,
        "trend_alert_min_change_point_strength": 0.7,
        "trend_alert_max_per_7d": 2,
        "trend_alert_max_per_workspace_7d": 0,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_candidate_reason_accepts_confirmed_high_score() -> None:
    row = {
        "signal_score": 0.82,
        "doc_count": 7,
        "source_count": 5,
        "has_recent_change_point": False,
        "change_point_strength": 0.0,
    }

    assert trend_alerts._candidate_reason(row, _settings()) == "high_score"


def test_candidate_reason_rejects_underconfirmed_signal() -> None:
    row = {
        "signal_score": 0.95,
        "doc_count": 4,
        "source_count": 5,
        "has_recent_change_point": True,
        "change_point_strength": 0.9,
    }

    assert trend_alerts._candidate_reason(row, _settings()) is None


def test_candidate_reason_accepts_strong_change_point() -> None:
    row = {
        "signal_score": 0.75,
        "doc_count": 8,
        "source_count": 4,
        "has_recent_change_point": True,
        "change_point_strength": 0.8,
    }

    assert trend_alerts._candidate_reason(row, _settings()) == "change_point"


def test_weekly_capacity_caps_alerts_to_two() -> None:
    assert trend_alerts._remaining_weekly_capacity(0, _settings()) == 2
    assert trend_alerts._remaining_weekly_capacity(1, _settings()) == 1
    assert trend_alerts._remaining_weekly_capacity(2, _settings()) == 0
    assert trend_alerts._remaining_weekly_capacity(3, _settings()) == 0


@pytest.mark.asyncio
async def test_fair_candidate_query_filters_workspace_before_global_limit() -> None:
    class Result:
        def mappings(self):
            return self

        def all(self):
            return [
                {
                    "id": "design-1",
                    "workspace_id": "design",
                    "signal_score": 0.82,
                    "doc_count": 7,
                    "source_count": 4,
                }
            ]

    class Session:
        async def execute(self, statement, params):
            query = str(statement)
            assert params["max_per_workspace_7d"] == 1
            assert "ROW_NUMBER() OVER" in query
            assert "workspace_rank = 1" in query
            assert query.index("workspace_rank = 1") < query.index("LIMIT :limit")
            assert "COALESCE(sbw.sent_count_7d, 0) < :max_per_workspace_7d" in query
            return Result()

    rows = await trend_alerts._fetch_candidates(
        Session(), settings=_settings(trend_alert_max_per_workspace_7d=1), limit=2
    )
    assert [row["id"] for row in rows] == ["design-1"]


@pytest.mark.asyncio
async def test_dry_run_reports_fair_candidates_without_sending(monkeypatch) -> None:
    class Session:
        def __init__(self, engine):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

    async def no_schema():
        pass

    async def sent_count(session):
        return 0

    async def candidates(session, *, settings, limit):
        assert settings.trend_alert_max_per_workspace_7d == 1
        return [
            {
                "id": "disruption-1",
                "workspace_id": "disruption",
                "title": "Disruption",
                "signal_score": 0.9,
                "doc_count": 7,
                "source_count": 4,
            },
            {
                "id": "design-1",
                "workspace_id": "design",
                "title": "Design",
                "signal_score": 0.82,
                "doc_count": 6,
                "source_count": 3,
            },
        ]

    async def unexpected_send(message):
        pytest.fail("dry-run sent a Telegram message")

    monkeypatch.setattr(trend_alerts, "ensure_trend_alerts_table", no_schema)
    monkeypatch.setattr(trend_alerts, "get_settings", lambda: _settings(
        trend_alerts_enabled=True,
        trend_alert_max_per_run=2,
        trend_alert_max_per_workspace_7d=1,
    ))
    monkeypatch.setattr(trend_alerts, "get_engine", lambda: None)
    monkeypatch.setattr(trend_alerts, "AsyncSession", Session)
    monkeypatch.setattr(trend_alerts, "_sent_alert_count_7d", sent_count)
    monkeypatch.setattr(trend_alerts, "_fetch_candidates", candidates)
    monkeypatch.setattr(trend_alerts, "send_telegram_alert_message", unexpected_send)

    result = await trend_alerts.run_urgent_trend_alerts(dry_run=True)
    assert result["sent"] == 0
    assert result["max_per_workspace_7d"] == 1
    assert [row["workspace_id"] for row in result["alerts"]] == [
        "disruption", "design"
    ]


def test_alert_message_is_urgent_not_digest() -> None:
    message = trend_alerts._build_alert_message(
        {
            "workspace_id": "disruption",
            "title": "AI browser agents are moving into production design workflows",
            "signal_score": 0.821,
            "doc_count": 7,
            "source_count": 5,
            "change_point_strength": 0.0,
            "detected_at": "2026-04-18T12:00:00Z",
            "insight": "Multiple independent sources describe the same shift.",
            "opportunity": "Watch for new interaction patterns in tooling.",
            "keywords": ["agents", "browser", "design"],
        },
        "high_score",
    )

    # Headline (the actual news) leads; technical jargon labels are gone.
    assert message.startswith("Срочный тренд · disruption")
    assert "AI browser agents are moving into production design workflows" in message
    assert "daily digest" not in message.lower()
    # Evidence weight is shown in plain Russian, not as a raw score line.
    assert "Объём: 7 материалов · 5 источников" in message
    assert "Теги: agents · browser · design" in message
    # Detected timestamp is rendered as readable Moscow time, not ISO/UTC.
    assert "Время: 18.04.2026 15:00 МСК" in message
    assert "2026-04-18T12:00:00Z" not in message
    # No emoji in the rendered message.
    assert all(ord(ch) < 0x2190 for ch in message)


def test_alert_prefers_russian_title() -> None:
    message = trend_alerts._build_alert_message(
        {
            "workspace_id": "disruption",
            "title": "Apple raises Mac and iPad prices, spares iPhone for now",
            "title_ru": "Apple поднимает цены на Mac и iPad, не трогая iPhone",
            "signal_score": 0.816,
            "doc_count": 7,
            "source_count": 5,
            "change_point_strength": 0.0,
            "detected_at": "2026-06-26T08:20:00.156104+00:00",
            "insight": "Подорожание затрагивает железо, но не флагманский телефон.",
            "opportunity": "",
            "keywords": ["Apple", "MacBook", "iPad"],
        },
        "high_score",
    )

    assert "Apple поднимает цены на Mac и iPad, не трогая iPhone" in message
    # The English headline is replaced, not appended.
    assert "Apple raises Mac and iPad prices" not in message
    assert "Суть: Подорожание затрагивает железо" in message


def test_alert_falls_back_to_english_title_when_no_ru() -> None:
    message = trend_alerts._build_alert_message(
        {
            "workspace_id": "disruption",
            "title": "Anthropic Moves Toward Deal with US",
            "title_ru": None,
            "signal_score": 0.802,
            "doc_count": 5,
            "source_count": 4,
            "change_point_strength": 0.0,
            "detected_at": "2026-06-27T03:35:53.485044+00:00",
            "keywords": ["Anthropic"],
        },
        "high_score",
    )

    assert "Anthropic Moves Toward Deal with US" in message


def test_alert_message_drops_boilerplate_insight() -> None:
    message = trend_alerts._build_alert_message(
        {
            "workspace_id": "disruption",
            "title": "Apple raises Mac and iPad prices, spares iPhone for now",
            "signal_score": 0.816,
            "doc_count": 7,
            "source_count": 5,
            "change_point_strength": 0.0,
            "detected_at": "2026-06-26T08:20:00.156104+00:00",
            "insight": "7 related posts across 5 sources.",
            "opportunity": "",
            "keywords": ["Apple", "App Store", "MacBook", "iPad"],
        },
        "high_score",
    )

    # Count-restating boilerplate must not appear as a "Суть" line.
    assert "Суть" not in message
    assert "7 related posts across 5 sources" not in message
    assert "Время: 26.06.2026 11:20 МСК" in message
