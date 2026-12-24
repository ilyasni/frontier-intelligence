"""Paginated, read-only signal cards for the Tab5 display."""

from __future__ import annotations

import re
from datetime import UTC, datetime

from fastapi import APIRouter
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from mcp.tools.display_dashboard import DISPLAY_WORKSPACES
from shared.config import get_settings
from shared.db import get_engine

router = APIRouter()
_TAGS = re.compile(r"<[^>]+>")
_SPACE = re.compile(r"\s+")
_GENERIC_COUNTS = re.compile(r"^\d+\s+материал\w*\s+из\s+\d+\s+источник\w*\.?$", re.I)


class DisplayFeedRequest(BaseModel):
    model_config = {"extra": "forbid"}

    workspaces: list[str] = Field(
        default_factory=lambda: ["design", "ai_trends", "auto_hmi"], min_length=1, max_length=3
    )
    limit: int = Field(default=16, ge=1, le=50)
    offset: int = Field(default=0, ge=0, le=100000)

    @field_validator("workspaces")
    @classmethod
    def validate_workspaces(cls, value: list[str]) -> list[str]:
        if not set(value) <= DISPLAY_WORKSPACES or len(value) != len(set(value)):
            raise ValueError("workspaces must be distinct display workspaces")
        return value


_CANDIDATES = """
    SELECT 'trend' AS kind, tc.id, tc.workspace_id AS workspace,
           tc.title, tc.title_ru, tc.insight AS summary,
           tc.created_at, tc.doc_ids,
           COALESCE(tc.doc_count, 0) AS doc_count,
           COALESCE(tc.source_count, 0) AS source_count,
           CASE WHEN tc.signal_stage = 'stable'
             AND tc.detected_at >= NOW() - (:window_hours * INTERVAL '1 hour')
             AND tc.doc_count >= :min_docs AND tc.source_count >= :min_sources
             AND (tc.signal_score >= :min_score OR
                  (tc.has_recent_change_point IS TRUE
                   AND tc.signal_score >= :change_score
                   AND tc.change_point_strength >= :min_change_strength))
             THEN 'urgent' ELSE 'stable' END AS stage
    FROM trend_clusters tc
    WHERE tc.workspace_id = ANY(:workspaces)
      AND tc.pipeline = 'stable' AND tc.signal_stage = 'stable'
    UNION ALL
    SELECT 'emerging' AS kind, es.id, es.workspace_id AS workspace,
           es.title, NULL AS title_ru, NULL AS summary,
           es.created_at, es.doc_ids,
           jsonb_array_length(COALESCE(es.doc_ids, '[]'::jsonb)) AS doc_count,
           COALESCE(es.source_count, 0) AS source_count,
           es.signal_stage AS stage
    FROM emerging_signals es
    WHERE es.workspace_id = ANY(:workspaces)
      AND es.signal_stage IN ('stable', 'emerging', 'weak')
"""


_SNAPSHOT = f"""
    WITH candidates AS ({_CANDIDATES}), snapshot AS (
        SELECT candidates.*, cache.title_ru AS cached_title_ru
        FROM candidates
        LEFT JOIN display_title_translations cache
          ON cache.workspace_id = candidates.workspace
         AND cache.kind = candidates.kind AND cache.entity_id = candidates.id
         AND cache.source_title = candidates.title
    )
"""


def _params(req: DisplayFeedRequest) -> dict:
    settings = get_settings()
    return {
        "workspaces": req.workspaces,
        "limit": req.limit,
        "offset": req.offset,
        "min_docs": settings.trend_alert_min_doc_count,
        "window_hours": settings.trend_alert_window_hours,
        "min_sources": settings.trend_alert_min_source_count,
        "min_score": settings.trend_alert_min_signal_score,
        "change_score": settings.trend_alert_change_point_min_signal_score,
        "min_change_strength": settings.trend_alert_min_change_point_strength,
    }


def _epoch(value: datetime | None) -> int | None:
    return int(value.timestamp()) if value else None


def _card(row: dict) -> dict:
    translated = row.get("cached_title_ru") or row.get("title_ru")
    title = str(translated or row["title"]).strip()
    insight = _SPACE.sub(" ", _TAGS.sub(" ", str(row.get("summary") or ""))).strip()
    source_excerpt = _SPACE.sub(" ", _TAGS.sub(" ", str(row.get("post_content") or ""))).strip()
    if insight and not _GENERIC_COUNTS.fullmatch(insight):
        summary = insight[:500]
    elif source_excerpt:
        summary = "Из источника: " + source_excerpt[:486]
    else:
        summary = "Вывод пока не сформирован"
    return {
        "id": f"{row['kind']}:{row['id']}",
        "workspace": row["workspace"],
        "kind": row["kind"],
        "title": title,
        "translation_pending": not bool(translated) and not bool(re.search(r"[А-Яа-яЁё]", title)),
        "summary": summary,
        "stage": row["stage"],
        "doc_count": int(row["doc_count"] or 0),
        "source_count": int(row["source_count"] or 0),
        "evidence_count": int(row["evidence_count"] or 0),
        "first_detected_ts": _epoch(row.get("created_at")),
        "first_evidence_ts": _epoch(row.get("first_evidence_at")),
        "last_evidence_ts": _epoch(row.get("last_evidence_at")),
        "source_name": row.get("source_name"),
        "source_url": row.get("source_url"),
    }


@router.post("/get_display_feed")
async def get_display_feed(req: DisplayFeedRequest) -> dict:
    now = datetime.now(UTC)
    params = _params(req)
    async with AsyncSession(get_engine()) as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        count_result = await session.execute(
            text(f"""{_SNAPSHOT}
                SELECT COUNT(*) AS total,
                       md5(COALESCE(string_agg(row_to_json(snapshot)::text, E'\\n'
                           ORDER BY kind, id), '')) AS source_revision
                FROM snapshot
            """), params
        )
        metadata = count_result.mappings().one()
        total = int(metadata["total"])
        source_revision = metadata["source_revision"]
        if not total or req.offset >= total:
            return {
                "cards": [],
                "total": total,
                "source_revision": source_revision,
                "offset": req.offset,
                "next_offset": None,
                "ts": int(now.timestamp()),
            }
        result = await session.execute(
            text(f"""
                {_SNAPSHOT}, page AS (
                    SELECT * FROM snapshot
                    ORDER BY CASE stage WHEN 'urgent' THEN 0 WHEN 'stable' THEN 1
                                       WHEN 'emerging' THEN 2 ELSE 3 END,
                             doc_count DESC, source_count DESC, kind, id
                    LIMIT :limit OFFSET :offset
                )
                SELECT page.*,
                       jsonb_array_length(COALESCE(page.doc_ids, '[]'::jsonb)) AS evidence_count,
                       evidence.first_evidence_at, evidence.last_evidence_at,
                       evidence.source_name, evidence.source_url, evidence.post_content
                FROM page
                LEFT JOIN LATERAL (
                    SELECT MIN(COALESCE(p.published_at, p.created_at)) AS first_evidence_at,
                           MAX(COALESCE(p.published_at, p.created_at)) AS last_evidence_at,
                           (ARRAY_AGG(s.name ORDER BY
                             COALESCE(p.published_at, p.created_at) DESC))[1] AS source_name,
                           (ARRAY_AGG(COALESCE(
                             NULLIF(p.extra->>'url', ''),
                             CASE WHEN s.source_type = 'telegram'
                                   AND s.tg_channel IS NOT NULL
                                   AND p.external_id ~ '^[0-9]+$'
                                  THEN 'https://t.me/' || LTRIM(s.tg_channel, '@')
                                       || '/' || p.external_id END,
                             CASE WHEN p.external_id ~ '^https?://[^/]+'
                                  THEN p.external_id END)
                             ORDER BY COALESCE(p.published_at, p.created_at) DESC))[1]
                             AS source_url,
                           (ARRAY_AGG(LEFT(p.content, 500) ORDER BY
                             COALESCE(p.published_at, p.created_at) DESC))[1]
                             AS post_content
                    FROM jsonb_array_elements_text(COALESCE(page.doc_ids, '[]'::jsonb)) doc(id)
                    JOIN posts p ON p.id = doc.id AND p.workspace_id = page.workspace
                    LEFT JOIN sources s ON s.id = p.source_id AND s.workspace_id = page.workspace
                ) evidence ON TRUE
                ORDER BY CASE page.stage WHEN 'urgent' THEN 0 WHEN 'stable' THEN 1
                                         WHEN 'emerging' THEN 2 ELSE 3 END,
                         page.doc_count DESC, page.source_count DESC, page.kind, page.id
            """),
            params,
        )
        cards = [_card(dict(row)) for row in result.mappings().all()]
    next_offset = req.offset + len(cards)
    return {
        "cards": cards,
        "total": total,
        "source_revision": source_revision,
        "offset": req.offset,
        "next_offset": next_offset if next_offset < total else None,
        "ts": int(now.timestamp()),
    }
