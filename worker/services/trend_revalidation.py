"""Persist withdrawn stable trends and retry removal from the search index."""

import json
from typing import Any

from sqlalchemy import text


async def retract_trends(
    session: Any,
    *,
    workspace_id: str,
    run_id: str,
    rejected: list[dict],
    retained_ids: set[str],
) -> list[str]:
    """Withdraw rejected stable rows while preserving their evidence and history."""
    if not workspace_id or not workspace_id.strip():
        raise ValueError("workspace_id is required")

    updated: list[str] = []
    seen: set[str] = set()
    for item in rejected:
        trend_id = str(item.get("id") or "").strip()
        if not trend_id or trend_id in retained_ids or trend_id in seen:
            continue
        seen.add(trend_id)
        result = await session.execute(
            text(
                """
                UPDATE trend_clusters
                SET pipeline = 'retracted',
                    signal_stage = 'weak',
                    explainability = COALESCE(explainability, '{}'::jsonb)
                        || jsonb_build_object(
                            'revalidation', jsonb_build_object(
                                -- asyncpg needs explicit types for jsonb_build_object bind arguments.
                                'run_id', CAST(:run_id AS text),
                                'reason', CAST(:reason AS text),
                                'source_diversity_score', CAST(:source_diversity_score AS double precision),
                                'source_diversity_mode', CAST(:source_diversity_mode AS text),
                                'pairwise_cohesion', CAST(:pairwise_cohesion AS jsonb)
                            )
                        ),
                    updated_at = NOW()
                WHERE workspace_id = :workspace_id
                  AND id = :id
                  AND pipeline = 'stable'
                RETURNING id
                """
            ),
            {
                "workspace_id": workspace_id,
                "id": trend_id,
                "run_id": run_id,
                "reason": item.get("reason"),
                "source_diversity_score": item.get("source_diversity_score"),
                "source_diversity_mode": item.get("source_diversity_mode"),
                "pairwise_cohesion": json.dumps(item.get("pairwise_cohesion")),
            },
        )
        changed_id = result.scalar_one_or_none()
        if changed_id is not None:
            updated.append(str(changed_id))
    return updated


async def sync_retracted_trends(session: Any, qdrant: Any, workspace_id: str) -> int:
    """Retry Qdrant removal for every withdrawn row in one workspace."""
    if not workspace_id or not workspace_id.strip():
        raise ValueError("workspace_id is required")
    result = await session.execute(
        text(
            """
            SELECT id FROM trend_clusters
            WHERE workspace_id = :workspace_id AND pipeline = 'retracted'
            """
        ),
        {"workspace_id": workspace_id},
    )
    ids = [str(value) for value in result.scalars().all()]
    if ids:
        await qdrant.delete_trend_clusters(workspace_id=workspace_id, cluster_ids=ids)
    return len(ids)
