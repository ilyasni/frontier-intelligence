"""Проверка изоляции панели и переводов на отдельном PostgreSQL без LLM."""
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine


@pytest.mark.integration
async def test_display_workspace_isolation(monkeypatch):
    from mcp.tools import display_dashboard as dashboard, display_feed as feed
    from scripts import backfill_display_titles as titles

    url = os.getenv("WORMSOFT_LEDGER_TEST_DATABASE_URL")
    if not url:
        pytest.skip("нужна изолированная БД")
    from asyncpg.exceptions import RaiseError

    schema = "display_test_" + uuid4().hex
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}})
    sql = Path(__file__).resolve().parents[1] / "storage/postgres"
    monkeypatch.setattr(dashboard, "read_enrichment_queue", AsyncMock(return_value={}))
    monkeypatch.setattr(feed, "get_settings", lambda: SimpleNamespace(
        trend_alert_min_doc_count=3, trend_alert_window_hours=48,
        trend_alert_min_source_count=2, trend_alert_min_signal_score=0.7,
        trend_alert_change_point_min_signal_score=0.6, trend_alert_min_change_point_strength=0.5,
    ))
    for module in (dashboard, feed, titles):
        monkeypatch.setattr(module, "get_engine", lambda: engine)
    try:
        async with engine.begin() as conn:
            await conn.execute(text(f"CREATE SCHEMA {schema}"))
            raw = (await conn.get_raw_connection()).driver_connection
            await raw.execute((sql / "init.sql").read_text(encoding="utf-8"))
            await raw.execute("""
                INSERT INTO workspaces(id, name) VALUES ('design', 'd'), ('auto_hmi', 'a');
                INSERT INTO posts(id, workspace_id, external_id, content)
                    VALUES ('p', 'design', '1', 'd'), ('q', 'auto_hmi', '2', 'a');
                INSERT INTO indexing_status(post_id, last_processed_at) VALUES ('p', NOW()), ('q', NOW());
                INSERT INTO emerging_signals(id, workspace_id, signal_key, title)
                    VALUES ('e', 'design', 'example', 'Original');
            """)
            # Воспроизводим установленную октябрьскую схему с общей датой и старым кэшем.
            await raw.execute("""
                ALTER TABLE workspaces DROP COLUMN IF EXISTS dashboard_enabled_at;
                CREATE TABLE IF NOT EXISTS dashboard_metric_epoch (id boolean PRIMARY KEY, enabled_at timestamptz);
                INSERT INTO dashboard_metric_epoch VALUES (TRUE, NOW() - interval '2 days')
                    ON CONFLICT (id) DO UPDATE SET enabled_at = EXCLUDED.enabled_at;
                DROP TABLE display_title_translations;
                CREATE TABLE display_title_translations (
                    kind text, entity_id text, source_title text, title_ru text,
                    attempted_at timestamptz DEFAULT NOW(), translated_at timestamptz,
                    PRIMARY KEY (kind, entity_id)
                );
                INSERT INTO display_title_translations (kind, entity_id, source_title, title_ru)
                    VALUES ('emerging', 'e', 'Original', 'Перевод');
            """)
            migration = sql / "migrations/20261224_display_workspace.sql"
            await raw.execute("""
                INSERT INTO display_title_translations (kind, entity_id, source_title)
                    VALUES ('trend', 'unbound', 'Original')
            """)
            with pytest.raises(RaiseError, match="Cannot determine workspace"):
                async with conn.begin_nested():
                    await raw.execute(migration.read_text(encoding="utf-8"))
            assert await raw.fetchval("SELECT count(*) FROM display_title_translations") == 2
            await raw.execute("DELETE FROM display_title_translations WHERE entity_id = 'unbound'")
            for _ in range(2):
                await raw.execute(migration.read_text(encoding="utf-8"))
        request = dashboard.DisplayDashboardRequest(workspaces=["design"])
        assert (await dashboard.get_display_dashboard(request))["pipeline"]["processed_24h"] == 1
        both = dashboard.DisplayDashboardRequest(workspaces=["design", "auto_hmi"])
        assert (await dashboard.get_display_dashboard(both))["pipeline"]["processed_24h"] == 2
        async with engine.begin() as conn:
            await conn.execute(text("UPDATE workspaces SET dashboard_enabled_at = NOW() WHERE id = 'auto_hmi'"))
        assert (await dashboard.get_display_dashboard(both))["pipeline"]["processed_24h"] is None
        assert (await dashboard.get_display_dashboard(request))["pipeline"]["processed_24h"] == 1
        view = feed.DisplayFeedRequest(workspaces=["design"])
        assert (await feed.get_display_feed(view))["cards"][0]["title"] == "Перевод"
        # Совпадение ID и исходного заголовка в другом workspace не меняет перевод.
        await titles._save_translation(
            {"kind": "emerging", "id": "e", "title": "Original", "workspace_id": "auto_hmi"},
            "Чужой перевод",
        )
        assert (await feed.get_display_feed(view))["cards"][0]["title"] == "Перевод"
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM display_title_translations WHERE workspace_id = 'design'"))
            rows = await conn.execute(text(titles._PENDING), {"workspaces": ["design"], "limit": 1, "retry_failed": False})
            assert rows.mappings().one()["workspace_id"] == "design"
        assert (await feed.get_display_feed(view))["cards"][0]["title"] == "Переводится: Original"
    finally:
        try:
            async with engine.begin() as conn:
                await conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        finally:
            await engine.dispose()
