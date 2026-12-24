"""Translate a bounded batch of active display titles through the configured GigaChat proxy.

Run repeatedly from the application environment until ``pending=0``. The display
endpoint never invokes an LLM; the source title is the cache invalidation key.
"""

from __future__ import annotations

import argparse
import asyncio
import re

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.db import get_engine
from worker.llm_router_client import LLMRouterClient

_CYRILLIC = re.compile(r"[А-Яа-яЁё]")
_WORKSPACES = ["design", "ai_trends", "auto_hmi"]
_PENDING = """
    WITH active AS (
        SELECT 'trend' AS kind, workspace_id, id, title, created_at FROM trend_clusters
        WHERE workspace_id = ANY(:workspaces) AND pipeline = 'stable' AND signal_stage = 'stable'
        UNION ALL
        SELECT 'emerging' AS kind, workspace_id, id, title, created_at FROM emerging_signals
        WHERE workspace_id = ANY(:workspaces) AND signal_stage IN ('stable', 'emerging', 'weak')
    )
    SELECT a.kind, a.workspace_id, a.id, a.title FROM active a
    LEFT JOIN display_title_translations c
      ON c.workspace_id = a.workspace_id AND c.kind = a.kind AND c.entity_id = a.id AND c.source_title = a.title
    WHERE c.entity_id IS NULL OR c.source_title <> a.title
       OR (c.title_ru IS NULL AND (:retry_failed OR c.attempted_at < NOW() - INTERVAL '1 hour'))
    ORDER BY CASE WHEN a.title ~ '[А-Яа-яЁё]' THEN 1 ELSE 0 END,
             CASE WHEN c.entity_id IS NULL THEN 0 ELSE 1 END,
             a.created_at DESC NULLS LAST, a.kind, a.id
    LIMIT :limit
"""


def _clean_translation(raw: str) -> str | None:
    result = str(raw or "").strip().strip('"«»').strip()
    if not result or not _CYRILLIC.search(result) or result.endswith(("...", "…")):
        return None
    return result


def _completed_translation(response) -> str | None:
    if response.finish_reason != "stop" or response.usage.completion_tokens >= 512:
        return None
    return _clean_translation(response.content)


async def backfill(limit: int = 20, *, retry_failed: bool = False) -> tuple[int, int]:
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    async with AsyncSession(get_engine()) as session:
        rows = (
            (await session.execute(text(_PENDING), {"workspaces": _WORKSPACES, "limit": limit, "retry_failed": retry_failed}))
            .mappings()
            .all()
        )
    client = LLMRouterClient(service_name="mcp")
    completed = 0
    failed = 0
    try:
        for row in rows:
            original = str(row["title"] or "").strip()
            if not original:
                failed += 1
                continue
            if _CYRILLIC.search(original) and not re.search(r"[A-Za-z]{5,}", original):
                translated = original
            else:
                try:
                    response = await client.chat(
                        system=(
                            "Переведи заголовок тренда на русский язык полностью. "
                            "Сохрани имена брендов и технические термины. "
                            "Верни только заголовок, без кавычек, сокращений, "
                            "многоточия и пояснений."
                        ),
                        user=original,
                        task="mcp_synthesis",
                        max_tokens=512,
                    )
                    translated = _completed_translation(response)
                except Exception as exc:
                    print(f"translation failed for {row['kind']}:{row['id']}: {type(exc).__name__}")
                    failed += 1
                    await _save_translation(row, None)
                    continue
            if not translated:
                failed += 1
                await _save_translation(row, None)
                continue
            await _save_translation(row, translated)
            completed += 1
    finally:
        await client.close()
    return completed, failed


async def _save_translation(row: dict, title_ru: str | None) -> None:
    async with AsyncSession(get_engine()) as session:
        await session.execute(
            text("""
                INSERT INTO display_title_translations
                    (workspace_id, kind, entity_id, source_title, title_ru, attempted_at, translated_at)
                VALUES (:workspace_id, :kind, :id, :source_title, CAST(:title_ru AS TEXT), NOW(),
                        CASE WHEN CAST(:title_ru AS TEXT) IS NULL THEN NULL ELSE NOW() END)
                ON CONFLICT (workspace_id, kind, entity_id) DO UPDATE SET
                    source_title = EXCLUDED.source_title,
                    title_ru = EXCLUDED.title_ru,
                    attempted_at = NOW(),
                    translated_at = EXCLUDED.translated_at
            """),
            {
                "workspace_id": row["workspace_id"],
                "kind": row["kind"],
                "id": row["id"],
                "source_title": str(row["title"] or ""),
                "title_ru": title_ru,
            },
        )
        await session.commit()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--retry-failed", action="store_true")
    args = parser.parse_args()
    completed, failed = asyncio.run(backfill(args.limit, retry_failed=args.retry_failed))
    print(f"completed={completed} failed={failed}")


if __name__ == "__main__":
    main()
