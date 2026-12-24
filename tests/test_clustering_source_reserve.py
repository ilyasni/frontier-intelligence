"""Source reserve keeps smaller feeds visible in the clustering candidate window."""

import re
import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from worker.services import semantic_clustering as clustering


@pytest.fixture
def candidate_db(monkeypatch):
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        """
        CREATE TABLE sources (id TEXT PRIMARY KEY, source_score REAL, source_authority REAL);
        CREATE TABLE posts (
            id TEXT PRIMARY KEY, workspace_id TEXT, source_id TEXT, content TEXT,
            published_at TEXT, relevance_score REAL, tags TEXT, extra TEXT
        );
        CREATE TABLE indexing_status (post_id TEXT PRIMARY KEY, embedding_status TEXT);
        """
    )
    now = datetime.now(UTC)

    def add(source, index, age_hours, *, workspace="design", relevance=0.8, status="done"):
        post_id = f"{workspace}-{source}-{index}"
        db.execute("INSERT OR IGNORE INTO sources VALUES (?, 0.5, 0.5)", (source,))
        db.execute(
            "INSERT INTO posts VALUES (?, ?, ?, ?, ?, ?, '[]', '{}')",
            (
                post_id,
                workspace,
                source,
                post_id,
                (now - timedelta(hours=age_hours)).isoformat(),
                relevance,
            ),
        )
        db.execute("INSERT INTO indexing_status VALUES (?, ?)", (post_id, status))

    async def sqlite_rows(_session, sql, params):
        sql = re.sub(r"'([^']*)'::jsonb", r"'\1'", sql)
        sqlite_params = dict(params)
        sqlite_params["window_start"] = params["window_start"].isoformat()
        return [dict(row) for row in db.execute(sql, sqlite_params)]

    monkeypatch.setattr(clustering, "_rows", sqlite_rows)
    yield add
    db.close()


@pytest.mark.asyncio
async def test_reserve_selects_smaller_sources_before_recency_fill(candidate_db):
    for i in range(8):
        candidate_db("arxiv", i, i + 1)
    candidate_db("medium", 1, 12)
    candidate_db("ux", 1, 13)
    candidate_db("arxiv", 99, 0, workspace="ai_trends")
    candidate_db("ux", 2, 14, relevance=0.4)
    candidate_db("ux", 3, 15, status="dropped")
    candidate_db("ux", 4, 24 * 22)

    rows = await clustering._fetch_posts(None, "design", 21, 6, source_reserve=2)

    assert len(rows) == 6
    assert {row["workspace_id"] for row in rows} == {"design"}
    assert [row["source_id"] for row in rows].count("arxiv") == 4
    assert {row["source_id"] for row in rows} == {"arxiv", "medium", "ux"}


@pytest.mark.asyncio
async def test_reserve_does_not_shrink_window_when_only_one_source_qualifies(candidate_db):
    for i in range(8):
        candidate_db("arxiv", i, i + 1)

    rows = await clustering._fetch_posts(None, "design", 21, 6, source_reserve=2)

    assert len(rows) == 6
    assert {row["source_id"] for row in rows} == {"arxiv"}


@pytest.mark.asyncio
async def test_zero_reserve_preserves_recency_selection(candidate_db):
    for i in range(8):
        candidate_db("arxiv", i, i + 1)
    candidate_db("ux", 1, 12)

    rows = await clustering._fetch_posts(None, "design", 21, 6, source_reserve=0)

    assert [row["id"] for row in rows] == [f"design-arxiv-{i}" for i in range(6)]
