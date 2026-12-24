"""Bounded deterministic complete-link splitter for trend candidates."""
from __future__ import annotations

import heapq
import math
from datetime import timedelta
from typing import Any

from worker.services.clustering_math import cosine

try:
    import numpy as np
except ImportError:  # optional runtime acceleration
    np = None


_BOUNDARY_EPS = 1e-9


def _initial_scores(items: list[Any], threshold: float) -> list[list[float]]:
    """Cosines, with scalar re-decision at the exact edge boundary."""
    n = len(items)
    vectors = [item.vector for item in items]
    dimension = len(vectors[0]) if vectors else 0
    if any(len(vector) != dimension for vector in vectors):
        raise ValueError("vector dimensions differ")
    valid = [bool(vector) and all(math.isfinite(float(value)) for value in vector)
             and any(value != 0 for value in vector) for vector in vectors]
    if np is not None and dimension:
        rows = np.asarray([vector if okay else [0.0] * dimension
                           for vector, okay in zip(vectors, valid)], dtype=np.float64)
        norms = np.linalg.norm(rows, axis=1)
        norms[norms == 0] = 1.0
        normalized = rows / norms[:, None]
        matrix = normalized @ normalized.T
    else:
        matrix = None
    scores = [[float("-inf")] * n for _ in range(n)]
    for i in range(n):
        if not valid[i]:
            continue
        for j in range(i + 1, n):
            if not valid[j]:
                continue
            score = float(matrix[i, j]) if matrix is not None else cosine(vectors[i], vectors[j])
            if matrix is not None and abs(score - threshold) <= _BOUNDARY_EPS:
                score = cosine(vectors[i], vectors[j])
            if math.isfinite(score):
                scores[i][j] = score
    return scores


def split_complete_link(
    group: list[Any],
    similarity_threshold: float,
    max_gap_hours: int,
    max_component_size: int = 1024,
) -> tuple[list[list[Any]], dict]:
    """Partition one candidate into all-pairs coherent subgroups.

    The size guard returns the original group unchanged. Callers must keep their
    existing promotion gate for that diagnostic rather than treating it as a split.
    """
    if not math.isfinite(similarity_threshold):
        raise ValueError("similarity threshold must be finite")
    if max_gap_hours < 0 or max_component_size < 1:
        raise ValueError("time gap and component size must be nonnegative/positive")
    ids = [item.post_id for item in group]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate post_id")
    if len({item.workspace_id for item in group}) > 1:
        raise ValueError("mixed workspace_id")

    n = len(group)
    limit_exceeded = n > max_component_size
    if limit_exceeded:
        groups = [group]
    elif not group:
        groups = []
    else:
        items = sorted(group, key=lambda item: item.post_id)
        gap = timedelta(hours=max_gap_hours)
        scores = _initial_scores(items, similarity_threshold)
        if (max(item.published_at for item in items)
                - min(item.published_at for item in items) <= gap
                and all(scores[i][j] >= similarity_threshold
                        for i in range(n) for j in range(i + 1, n))):
            return [items], {
                "algorithm": "complete_link_v1",
                "parent_size": n,
                "subgroup_count": 1,
                "split": False,
                "limit_exceeded": False,
            }
        # Cluster identifiers remain stable while merged clusters get fresh IDs.
        members: dict[int, tuple[int, ...]] = {i: (i,) for i in range(n)}
        spans = {i: (item.published_at, item.published_at)
                 for i, item in enumerate(items)}
        neighbors: dict[int, dict[int, float]] = {i: {} for i in range(n)}
        heap: list[tuple[float, int, int, int, int]] = []

        def add_edge(left: int, right: int, score: float) -> None:
            neighbors[left][right] = score
            neighbors[right][left] = score
            # Disjoint sorted clusters have distinct first IDs; their full
            # signatures compare in the same order as these scalar indices.
            left_key, right_key = sorted((members[left][0], members[right][0]))
            heapq.heappush(heap, (-score, left_key, right_key, left, right))

        for i in range(n):
            for j in range(i + 1, n):
                if scores[i][j] >= similarity_threshold and (
                    max(items[i].published_at, items[j].published_at)
                    - min(items[i].published_at, items[j].published_at) <= gap
                ):
                    add_edge(i, j, scores[i][j])

        next_id = n
        while heap:
            negative_score, _, _, left, right = heapq.heappop(heap)
            if left not in members or right not in members:
                continue
            if neighbors[left].get(right) != -negative_score:
                continue
            lo = min(spans[left][0], spans[right][0])
            hi = max(spans[left][1], spans[right][1])
            if hi - lo > gap:
                continue
            common = neighbors[left].keys() & neighbors[right].keys()
            next_edges = []
            for other in common:
                other_lo, other_hi = spans[other]
                if max(hi, other_hi) - min(lo, other_lo) <= gap:
                    score = min(neighbors[left][other], neighbors[right][other])
                    next_edges.append((other, score))
            for other in neighbors[left].keys() | neighbors[right].keys():
                neighbors[other].pop(left, None)
                neighbors[other].pop(right, None)
            del neighbors[left], neighbors[right]
            merged = tuple(sorted(members.pop(left) + members.pop(right)))
            del spans[left], spans[right]
            members[next_id] = merged
            spans[next_id] = (lo, hi)
            neighbors[next_id] = {}
            for other, score in next_edges:
                add_edge(next_id, other, score)
            next_id += 1

        groups = [[items[i] for i in indices]
                  for indices in sorted(members.values(), key=lambda indices: indices[0])]

    diag = {
        "algorithm": "complete_link_v1",
        "parent_size": n,
        "subgroup_count": len(groups),
        "split": len(groups) > 1,
        "limit_exceeded": limit_exceeded,
    }
    return groups, diag


def coherent_candidates(
    group: list[Any],
    similarity_threshold: float,
    max_gap_hours: int,
    max_component_size: int = 1024,
    *,
    max_states: int = 20_000,
    max_cliques: int = 256,
) -> tuple[list[list[Any]], dict]:
    """Enumerate overlapping all-pairs candidates with bounded search work.

    One deterministic greedy candidate per seed supplies coherent coverage if
    enumeration stops at either budget. No candidate can contain a pair below
    the cosine/time gates.
    """
    if not math.isfinite(similarity_threshold):
        raise ValueError("similarity threshold must be finite")
    if max_gap_hours < 0 or min(max_component_size, max_states, max_cliques) < 1:
        raise ValueError("gap must be nonnegative and budgets positive")
    ids = [item.post_id for item in group]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate post_id")
    if len({item.workspace_id for item in group}) > 1:
        raise ValueError("mixed workspace_id")

    items = sorted(group, key=lambda item: item.post_id)
    n = len(items)
    visited_states = 0
    truncated = False
    limit_exceeded = n > max_component_size
    enumerated_cliques = 0
    fallback_groups = 0
    if limit_exceeded:
        # An oversized parent cannot bypass the all-pairs guarantee. Singleton
        # candidates preserve every unit until a smaller component is supplied.
        candidates = [[item] for item in items]
        truncated = True
        fallback_groups = n
    elif not items:
        candidates = []
    else:
        gap = timedelta(hours=max_gap_hours)
        scores = _initial_scores(items, similarity_threshold)
        neighbors: list[set[int]] = [set() for _ in items]
        for i in range(n):
            for j in range(i + 1, n):
                if (scores[i][j] >= similarity_threshold
                        and abs(items[j].published_at - items[i].published_at) <= gap):
                    neighbors[i].add(j)
                    neighbors[j].add(i)
        if all(len(edges) == n - 1 for edges in neighbors):
            candidates = [items]
            enumerated_cliques = 1
        else:
            cliques: list[frozenset[int]] = []
            # Frame: (R, P, X, pivot candidates, next candidate index).
            # Explicit stack avoids Python's recursion limit on dense 1024-unit
            # components, while state and clique budgets cap branching.
            stack: list[tuple[tuple[int, ...], set[int], set[int], list[int] | None, int]] = [
                ((), set(range(n)), set(), None, 0)
            ]
            while stack:
                r, p, x, branch, cursor = stack[-1]
                if branch is None:
                    if visited_states >= max_states:
                        truncated = True
                        break
                    visited_states += 1
                    if not p and not x:
                        cliques.append(frozenset(r))
                        stack.pop()
                        if len(cliques) >= max_cliques and stack:
                            truncated = True
                            break
                        continue
                    if p or x:
                        pivot = min(p | x, key=lambda index: (-len(p & neighbors[index]), index))
                        branch = sorted(p - neighbors[pivot])
                    else:
                        branch = []
                    stack[-1] = (r, p, x, branch, 0)
                    continue
                if cursor >= len(branch):
                    stack.pop()
                    continue
                vertex = branch[cursor]
                stack[-1] = (r, p, x, branch, cursor + 1)
                if vertex not in p:
                    continue
                child_p = p & neighbors[vertex]
                child_x = x & neighbors[vertex]
                p.remove(vertex)
                x.add(vertex)
                stack.append((r + (vertex,), child_p, child_x, None, 0))

            enumerated_cliques = len(cliques)
            if truncated:
                # A disjoint complete-link fallback lets earlier groups consume
                # a bridge. Seed every vertex so late neighborhoods get a fair
                # coherent candidate even when BK stopped in ID order. Bitmasks
                # keep the repeated intersection bounded and inexpensive.
                neighbor_masks = [sum(1 << index for index in edges) for edges in neighbors]
                for seed in range(n):
                    members = [seed]
                    eligible = neighbor_masks[seed]
                    ranked = sorted(
                        neighbors[seed],
                        key=lambda index: (
                            -scores[min(seed, index)][max(seed, index)], index
                        ),
                    )
                    for vertex in ranked:
                        if eligible & (1 << vertex):
                            members.append(vertex)
                            eligible &= neighbor_masks[vertex]
                    cliques.append(frozenset(members))
                fallback_groups = n
            # Guard coverage even if an early budget ended inside the first branch.
            covered = set().union(*cliques) if cliques else set()
            cliques.extend(frozenset((i,)) for i in range(n) if i not in covered)
            unique = set(cliques)
            maximal = [members for members in unique
                       if not any(members < other for other in unique)]
            candidates = [[items[i] for i in sorted(members)]
                          for members in sorted(maximal, key=lambda group_ids:
                                                tuple(items[i].post_id for i in sorted(group_ids)))]

    diag = {
        "algorithm": "bounded_cliques_v1",
        "parent_size": n,
        "subgroup_count": len(candidates),
        "split": len(candidates) > 1,
        "limit_exceeded": limit_exceeded,
        "visited_states": visited_states,
        "truncated": truncated,
        "enumerated_cliques": enumerated_cliques,
        "fallback_groups": fallback_groups,
        "max_states": max_states,
        "max_cliques": max_cliques,
        "max_component_size": max_component_size,
    }
    return candidates, diag
