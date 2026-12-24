"""Bounded read-only summary for the Tab5 Frontier screen."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import redis.asyncio as aioredis
from fastapi import APIRouter
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.config import get_settings
from shared.db import get_engine
from shared.redis_streams import pending_times

router = APIRouter()
logger = logging.getLogger(__name__)
MOSCOW = ZoneInfo("Europe/Moscow")
DISPLAY_WORKSPACES = frozenset({"design", "ai_trends", "auto_hmi"})
STALE_PENDING_SECONDS = 300


class DisplayDashboardRequest(BaseModel):
    model_config = {"extra": "forbid"}

    days: int = Field(default=28, ge=28, le=28)
    workspaces: list[str] = Field(
        default_factory=lambda: ["design", "ai_trends", "auto_hmi"], min_length=1, max_length=3
    )

    @field_validator("workspaces")
    @classmethod
    def validate_workspaces(cls, value: list[str]) -> list[str]:
        if not set(value) <= DISPLAY_WORKSPACES or len(set(value)) != len(value):
            raise ValueError("workspaces must be distinct display workspaces")
        return value


def calendar_bounds(now: datetime) -> tuple[datetime, datetime]:
    local = now.astimezone(MOSCOW)
    monday = local.date() - timedelta(days=local.weekday())
    start = datetime.combine(monday - timedelta(days=14), datetime.min.time(), MOSCOW)
    end = datetime.combine(monday + timedelta(days=14), datetime.min.time(), MOSCOW)
    return start.astimezone(UTC), end.astimezone(UTC)


def calendar_days(rows: list[dict], now: datetime) -> list[str]:
    today = now.astimezone(MOSCOW).strftime("%Y%m%d")
    return sorted(
        {row["day"] for row in rows if isinstance(row.get("day"), str) and row["day"] <= today}
    )


def pipeline_snapshot(streams: list[dict]) -> dict:
    stream = next(
        (
            item
            for item in streams
            if item.get("stream") == "stream:posts:parsed"
            and item.get("group") == "enrichment_workers"
        ),
        None,
    )
    if not stream:
        return {"waiting": None, "in_progress": None, "state": "unavailable"}
    waiting, in_progress = stream.get("lag"), stream.get("pending")
    waiting = waiting if type(waiting) is int and waiting >= 0 else None
    in_progress = in_progress if type(in_progress) is int and in_progress >= 0 else None
    if (
        waiting is None
        or in_progress is None
        or not stream.get("last_delivered_id")
        or stream.get("diagnostics_ok") is False
    ):
        return {"waiting": waiting, "in_progress": in_progress, "state": "unavailable"}
    age = stream.get("max_pending_idle_seconds", stream.get("oldest_pending_age_seconds"))
    if in_progress and not isinstance(age, (int, float)):
        return {"waiting": waiting, "in_progress": in_progress, "state": "unavailable"}
    consumers = stream.get("consumers") or []
    active = any(
        isinstance(item.get("idle_seconds"), (int, float))
        and item["idle_seconds"] <= STALE_PENDING_SECONDS
        for item in consumers
    )
    if not active and waiting == 0 and in_progress == 0:
        state = "unavailable"
    elif (in_progress and age > STALE_PENDING_SECONDS) or ((waiting or in_progress) and not active):
        state = "delayed"
    else:
        state = "working"
    return {
        "waiting": waiting,
        "in_progress": in_progress,
        "state": state,
    }


async def read_enrichment_queue(redis_url: str) -> dict:
    """Read one consumer group without replacing unknown Redis fields with zero."""
    stream_name, group_name = "stream:posts:parsed", "enrichment_workers"
    client = aioredis.from_url(redis_url, decode_responses=True)
    try:
        groups = await client.xinfo_groups(stream_name)
        group = next((item for item in groups if item.get("name") == group_name), None)
        if group is None:
            return {"streams": []}
        item = {
            "stream": stream_name,
            "group": group_name,
            "lag": group.get("lag"),
            "pending": group.get("pending"),
            "last_delivered_id": group.get("last-delivered-id"),
            "oldest_pending_age_seconds": None,
            "consumers": None,
            "diagnostics_ok": True,
        }
        if type(item["pending"]) is int and item["pending"] > 0:
            try:
                age, idle = await pending_times(client, stream_name, group_name, item["pending"])
                item["oldest_pending_age_seconds"] = age
                item["max_pending_idle_seconds"] = idle
            except Exception as exc:
                logger.warning(
                    "display dashboard pending diagnostic unavailable: %s", type(exc).__name__
                )
                item["diagnostics_ok"] = False
        else:
            item["oldest_pending_age_seconds"] = 0.0
        try:
            consumers = await client.xinfo_consumers(stream_name, group_name)
            item["consumers"] = [
                {"idle_seconds": entry.get("idle", 0) / 1000.0} for entry in consumers
            ]
        except Exception as exc:
            logger.warning(
                "display dashboard consumer diagnostic unavailable: %s", type(exc).__name__
            )
            item["diagnostics_ok"] = False
        return {"streams": [item]}
    finally:
        await client.aclose()


def processed_count(count: int, now: datetime, enabled_at: datetime | None) -> int | None:
    if enabled_at is None or now - enabled_at < timedelta(hours=24):
        return None
    return count


@router.post("/get_display_dashboard")
async def get_display_dashboard(req: DisplayDashboardRequest) -> dict:
    now = datetime.now(UTC)
    start, end = calendar_bounds(now)
    calendar = {"available": False, "days": []}
    processed_24h = None
    try:
        async with AsyncSession(get_engine()) as session:
            result = await session.execute(
                text("""
                SELECT DISTINCT to_char(created_at AT TIME ZONE 'Europe/Moscow', 'YYYYMMDD') AS day
                FROM (
                    SELECT created_at FROM trend_clusters
                    WHERE workspace_id = ANY(:workspaces)
                      AND pipeline = 'stable' AND signal_stage = 'stable'
                      AND created_at >= :start AND created_at < :end
                    UNION ALL
                    SELECT created_at FROM emerging_signals
                    WHERE workspace_id = ANY(:workspaces)
                      AND signal_stage = 'stable'
                      AND created_at >= :start AND created_at < :end
                ) detected
            """),
                {"workspaces": req.workspaces, "start": start, "end": end},
            )
            calendar = {
                "available": True,
                "days": calendar_days([dict(row) for row in result.mappings().all()], now),
            }
            try:
                result = await session.execute(
                    text("""
                    SELECT (SELECT CASE WHEN COUNT(dashboard_enabled_at) = :expected
                                        THEN MAX(dashboard_enabled_at) END
                              FROM workspaces WHERE id = ANY(:workspaces)) AS enabled_at,
                           (SELECT COUNT(*) FROM indexing_status i
                              JOIN posts p ON p.id = i.post_id
                             WHERE p.workspace_id = ANY(:workspaces)
                               AND i.last_processed_at >= :cutoff
                               AND i.last_processed_at <= :now) AS processed
                """),
                    {
                        "cutoff": now - timedelta(hours=24), "now": now,
                        "workspaces": req.workspaces, "expected": len(req.workspaces),
                    },
                )
                row = result.mappings().one()
                processed_24h = processed_count(int(row["processed"]), now, row["enabled_at"])
            except Exception as exc:
                # Migration not installed yet: the count is unknown, never zero.
                logger.warning("display dashboard metric unavailable: %s", type(exc).__name__)
    except Exception as exc:
        logger.warning("display dashboard calendar unavailable: %s", type(exc).__name__)

    try:
        snapshot = await read_enrichment_queue(get_settings().redis_url)
        pipeline = pipeline_snapshot(snapshot.get("streams") or [])
    except Exception as exc:
        logger.warning("display dashboard queue unavailable: %s", type(exc).__name__)
        pipeline = pipeline_snapshot([])
    pipeline["processed_24h"] = processed_24h
    return {"ts": int(now.timestamp()), "calendar": calendar, "pipeline": pipeline}
