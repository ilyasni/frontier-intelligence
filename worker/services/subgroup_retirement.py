"""Retire emerging parents superseded by artifact-complete subgroups."""

from typing import Any

from sqlalchemy import text


async def retire_subgroup_parents(
    session: Any,
    workspace_id: str,
    existing_emerging: list[dict],
    processed_doc_ids: set[str],
    retained_emerging_ids: set[str],
    run_id: str,
) -> int:
    """Fade prior emerging rows touched by this cohort but not retained."""
    if not workspace_id or not workspace_id.strip():
        raise ValueError("workspace_id is required")
    processed = {str(value).strip() for value in processed_doc_ids if str(value).strip()}
    if not processed:
        return 0
    retained = {str(value).strip() for value in retained_emerging_ids}
    ids = sorted({
        str(row.get("id") or "").strip()
        for row in existing_emerging
        if str(row.get("workspace_id") or "").strip() == workspace_id
        and not str(row.get("signal_key") or "").startswith("claim-evidence:")
        and str(row.get("id") or "").strip() not in retained
        and (
            processed.intersection(str(value).strip() for value in row.get("doc_ids") or [])
            or row.get("_subgroup_alias_overlap") is True
        )
    } - {""})
    if not ids:
        return 0

    result = await session.execute(
        text(
            """
            UPDATE emerging_signals
            SET signal_stage = 'fading',
                explainability = COALESCE(explainability, '{}'::jsonb)
                    || jsonb_build_object(
                        'subgroup', jsonb_build_object(
                            'status', 'superseded',
                            'run_id', CAST(:run_id AS text)
                        )
                    ),
                updated_at = NOW()
            WHERE workspace_id = :workspace_id
              AND id = ANY(CAST(:ids AS text[]))
              AND NOT starts_with(COALESCE(signal_key, ''), 'claim-evidence:')
              AND (
                  signal_stage <> 'fading'
                  OR COALESCE(explainability->'subgroup'->>'status', '') <> 'superseded'
              )
            RETURNING id
            """
        ),
        {"workspace_id": workspace_id, "ids": ids, "run_id": run_id},
    )
    return len(result.scalars().all())
