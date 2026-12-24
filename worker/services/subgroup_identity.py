"""Deterministic one-to-one reuse of identities for split signal subgroups."""

from collections import defaultdict
from typing import Any


def _docs(row: dict[str, Any]) -> frozenset[str]:
    return frozenset(str(value).strip() for value in row.get("doc_ids") or [] if str(value).strip())


def assign_subgroup_identities(
    candidates: list[dict],
    existing_trends: list[dict],
    existing_emerging: list[dict],
    min_jaccard: float = 0.5,
) -> list[dict | None]:
    """Match each child to at most one prior signal in the same workspace.

    The returned mappings are the original prior rows, without rewritten keys or IDs.
    """
    result: list[dict | None] = [None] * len(candidates)
    candidate_docs: list[frozenset[str]] = []
    signatures: list[tuple[str, tuple[str, ...]]] = []
    seen_candidates: set[tuple[str, tuple[str, ...]]] = set()
    for candidate in candidates:
        workspace_id = str(candidate["workspace_id"]).strip()
        if not workspace_id:
            raise ValueError("workspace_id is required")
        docs = _docs(candidate)
        signature = (workspace_id, tuple(sorted(docs)))
        if signature in seen_candidates:
            raise ValueError("duplicate candidate document membership")
        seen_candidates.add(signature)
        candidate_docs.append(docs)
        signatures.append(signature)

    # Trend rows are canonical when both tables carry the same old signal key.
    prior_rows = sorted(
        ((0, row, "cluster_key") for row in existing_trends),
        key=lambda entry: (
            str(entry[1].get("workspace_id") or ""),
            str(entry[1].get("id") or ""),
            str(entry[1].get(entry[2]) or ""),
            tuple(sorted(_docs(entry[1]))),
        ),
    )
    prior_rows += sorted(
        ((1, row, "signal_key") for row in existing_emerging),
        key=lambda entry: (
            str(entry[1].get("workspace_id") or ""),
            str(entry[1].get("id") or ""),
            str(entry[1].get(entry[2]) or ""),
            tuple(sorted(_docs(entry[1]))),
        ),
    )
    canonical: list[tuple[str, str, dict, list[frozenset[str]]]] = []
    group_by_key: dict[tuple[str, str], int] = {}
    id_owner: dict[tuple[str, str], tuple[str, str]] = {}
    postings: dict[tuple[str, str], list[tuple[int, int]]] = defaultdict(list)
    for _, row, key_field in prior_rows:
        workspace_id = str(row.get("workspace_id") or "").strip()
        prior_id = str(row.get("id") or "").strip()
        old_key = str(row.get(key_field) or "").strip()
        if not workspace_id or not prior_id or not old_key:
            continue
        logical_key = (workspace_id, old_key)
        id_key = (workspace_id, prior_id)
        if id_key in id_owner and id_owner[id_key] != logical_key:
            continue
        group_index = group_by_key.get(logical_key)
        if group_index is None:
            group_index = len(canonical)
            group_by_key[logical_key] = group_index
            canonical.append((workspace_id, prior_id, row, []))
        id_owner[id_key] = logical_key
        docs = _docs(row)
        aliases = canonical[group_index][3]
        if docs and docs not in aliases:
            aliases.append(docs)
    for group_index, (workspace_id, _, _, aliases) in enumerate(canonical):
        for alias_index, docs in enumerate(aliases):
            for doc_id in docs:
                postings[(workspace_id, doc_id)].append((group_index, alias_index))

    edges: list[tuple[float, int, str, tuple[str, tuple[str, ...]], int, int]] = []
    for candidate_index, docs in enumerate(candidate_docs):
        if not docs:
            continue
        workspace_id = signatures[candidate_index][0]
        overlap_counts: dict[tuple[int, int], int] = defaultdict(int)
        for doc_id in docs:
            for prior_alias in postings.get((workspace_id, doc_id), ()):
                overlap_counts[prior_alias] += 1
        best_by_group: dict[int, tuple[float, int]] = {}
        for (group_index, alias_index), overlap in overlap_counts.items():
            alias_docs = canonical[group_index][3][alias_index]
            jaccard = overlap / (len(docs) + len(alias_docs) - overlap)
            if jaccard >= min_jaccard:
                best_by_group[group_index] = max(
                    best_by_group.get(group_index, (0.0, 0)), (jaccard, overlap)
                )
        for group_index, (jaccard, overlap) in best_by_group.items():
            _, prior_id, _, _ = canonical[group_index]
            edges.append(
                (-jaccard, -overlap, prior_id, signatures[candidate_index], candidate_index, group_index)
            )

    assigned_candidates: set[int] = set()
    assigned_priors: set[int] = set()
    for _, _, _, _, candidate_index, prior_index in sorted(edges):
        if candidate_index in assigned_candidates or prior_index in assigned_priors:
            continue
        result[candidate_index] = canonical[prior_index][2]
        assigned_candidates.add(candidate_index)
        assigned_priors.add(prior_index)
    return result
