"""Paginated, read-only signal cards for the Tab5 display."""

from __future__ import annotations

import hashlib
import json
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
           tc.created_at, NULL::timestamptz AS first_original_at,
           NULL::timestamptz AS last_original_at, tc.doc_ids, NULL::jsonb AS source_ids,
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
           es.title, NULL AS title_ru,
           es.explainability->'claim_pipeline'->>'summary_ru' AS summary,
           es.created_at,
           CASE WHEN es.signal_key LIKE 'claim-evidence:%' THEN es.first_seen_at END AS first_original_at,
           CASE WHEN es.signal_key LIKE 'claim-evidence:%' THEN es.last_seen_at END AS last_original_at,
           es.doc_ids, es.source_ids,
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


_STAGE_ORDER = {"urgent": 0, "stable": 1, "emerging": 2, "weak": 3}


def _same_claim(left: dict, right: dict) -> bool:
    left_title = _SPACE.sub(" ", str(left["title"]).strip()).casefold()
    right_title = _SPACE.sub(" ", str(right["title"]).strip()).casefold()
    if left["workspace"] != right["workspace"] or left_title != right_title:
        return False
    left_docs = set(left.get("doc_ids") or [])
    right_docs = set(right.get("doc_ids") or [])
    smaller = min(len(left_docs), len(right_docs))
    overlap = len(left_docs & right_docs)
    return smaller >= 5 and overlap >= 5 and overlap / smaller >= 0.9


def _deduplicate_candidates(rows: list[dict]) -> list[dict]:
    """Merge only exact claims with substantial shared evidence, retaining source IDs."""
    buckets: dict[tuple[str, str], list[list[dict]]] = {}
    for row in rows:
        key = (row["workspace"], _SPACE.sub(" ", str(row["title"]).strip()).casefold())
        groups = buckets.setdefault(key, [])
        group = next(
            (group for group in groups if all(_same_claim(row, member) for member in group)),
            None,
        )
        if group is None:
            groups.append([row])
        else:
            group.append(row)
    result = []
    for groups in buckets.values():
        for group in groups:
            winner = min(group, key=lambda row: (
                _STAGE_ORDER[row["stage"]], -int(row.get("doc_count") or 0),
                -int(row.get("source_count") or 0), str(row["kind"]), str(row["id"]),
            ))
            merged = winner.copy()
            if len(group) > 1:
                dates = [row["created_at"] for row in group if row.get("created_at") is not None]
                merged["created_at"] = min(dates) if dates else None
            merged["doc_ids"] = sorted({doc for row in group for doc in (row.get("doc_ids") or [])})
            merged["doc_count"] = len(merged["doc_ids"]) if len(group) > 1 else winner["doc_count"]
            if not (merged.get("cached_title_ru") or merged.get("title_ru")):
                merged["cached_title_ru"] = next(
                    (row.get("cached_title_ru") or row.get("title_ru") for row in group
                     if row.get("cached_title_ru") or row.get("title_ru")),
                    None,
                )
            if len(group) > 1 and all(isinstance(row.get("source_ids"), list) for row in group):
                merged["source_ids"] = sorted(
                    {source for row in group for source in row["source_ids"]}
                )
                merged["source_count"] = len(merged["source_ids"])
            elif len(group) > 1:
                merged["source_count"] = max(int(row.get("source_count") or 0) for row in group)
                merged["source_ids"] = None
            merged["merged_entity_ids"] = sorted({str(row["id"]) for row in group})
            result.append(merged)
    return result


def _attach_evidence(row: dict, evidence: dict) -> dict:
    card_row = {**row, **evidence}
    if (
        len(row["merged_entity_ids"]) > 1
        and evidence.get("matched_doc_count") == len(row["doc_ids"])
        and evidence.get("attributed_doc_count") == len(row["doc_ids"])
    ):
        source_ids = sorted(set(evidence.get("evidence_source_ids") or []))
        card_row["source_ids"] = source_ids
        card_row["source_count"] = len(source_ids)
    return card_row


def _card(row: dict) -> dict:
    translated = row.get("cached_title_ru") or row.get("title_ru")
    title = str(translated or row["title"]).strip()
    translation_pending = not bool(translated) and not bool(re.search(r"[А-Яа-яЁё]", title))
    if translation_pending:
        title = f"Переводится: {title}"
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
        "translation_pending": translation_pending,
        "summary": summary,
        "stage": row["stage"],
        "doc_count": int(row["doc_count"] or 0),
        "source_count": int(row["source_count"] or 0),
        "evidence_count": int(row["evidence_count"] or 0),
        "first_detected_ts": _epoch(row.get("created_at")),
        "first_evidence_ts": _epoch(row.get("first_original_at") or row.get("first_evidence_at")),
        "last_evidence_ts": _epoch(row.get("last_original_at") or row.get("last_evidence_at")),
        "source_name": row.get("source_name"),
        "source_url": row.get("source_url"),
        "source_ids": row.get("source_ids"),
        "merged_entity_ids": row.get("merged_entity_ids", [str(row["id"])]),
    }


@router.post("/get_display_feed")
async def get_display_feed(req: DisplayFeedRequest) -> dict:
    now = datetime.now(UTC)
    params = _params(req)
    async with AsyncSession(get_engine()) as session:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        candidates_result = await session.execute(
            text(f"""{_SNAPSHOT}
                SELECT * FROM snapshot ORDER BY workspace, kind, id
            """), params
        )
        candidates = _deduplicate_candidates(
            [dict(row) for row in candidates_result.mappings().all()]
        )
        candidates.sort(key=lambda row: (
            _STAGE_ORDER[row["stage"]], -int(row["doc_count"]),
            -int(row["source_count"]), row["kind"], row["id"],
        ))
        total = len(candidates)
        source_revision = hashlib.md5(
            json.dumps(candidates, sort_keys=True, default=str, ensure_ascii=False).encode(),
            usedforsecurity=False,
        ).hexdigest()
        if not total or req.offset >= total:
            return {
                "cards": [],
                "total": total,
                "source_revision": source_revision,
                "offset": req.offset,
                "next_offset": None,
                "ts": int(now.timestamp()),
            }
        page = candidates[req.offset : req.offset + req.limit]
        evidence_rows = await session.execute(
            text("""
                WITH page AS (
                    SELECT * FROM jsonb_to_recordset(CAST(:page AS jsonb))
                      AS rows(idx integer, workspace text, doc_ids jsonb)
                )
                SELECT page.idx,
                       jsonb_array_length(COALESCE(page.doc_ids, '[]'::jsonb)) AS evidence_count,
                       evidence.matched_doc_count, evidence.attributed_doc_count,
                       evidence.evidence_source_ids,
                       evidence.first_evidence_at, evidence.last_evidence_at,
                       evidence.source_name, evidence.source_url, evidence.post_content
                FROM page
                LEFT JOIN LATERAL (
                    SELECT MIN(COALESCE(p.published_at, p.created_at)) AS first_evidence_at,
                           MAX(COALESCE(p.published_at, p.created_at)) AS last_evidence_at,
                           COUNT(DISTINCT p.id) AS matched_doc_count,
                           COUNT(s.id) AS attributed_doc_count,
                           ARRAY_AGG(DISTINCT s.id) FILTER (WHERE s.id IS NOT NULL)
                             AS evidence_source_ids,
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
                ORDER BY page.idx
            """),
            {"page": json.dumps([
                {"idx": i, "workspace": row["workspace"], "doc_ids": row["doc_ids"]}
                for i, row in enumerate(page)
            ])},
        )
        evidence = {row["idx"]: dict(row) for row in evidence_rows.mappings().all()}
        cards = [_card(_attach_evidence(row, evidence[i])) for i, row in enumerate(page)]
    next_offset = req.offset + len(cards)
    return {
        "cards": cards,
        "total": total,
        "source_revision": source_revision,
        "offset": req.offset,
        "next_offset": next_offset if next_offset < total else None,
        "ts": int(now.timestamp()),
    }
