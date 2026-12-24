"""Artifact units: exact copies and explicitly truncated RSS echoes."""
from __future__ import annotations

import re
from typing import TYPE_CHECKING

from shared.provenance import ProvenancePost, exact_artifact_groups

if TYPE_CHECKING:
    from worker.services.semantic_clustering import ClusterPost


_TOKENS = re.compile(r"\w+", re.UNICODE)
_TRUNCATION_MARKERS = (("читать", "далее"), ("read", "more"), ("continue", "reading"))


def _tokens(value: str) -> tuple[str, ...]:
    return tuple(_TOKENS.findall((value or "").casefold()))


def independent_artifact_groups(posts: list[ClusterPost]) -> list[list[ClusterPost]]:
    """Return one deterministic atomic unit per exact artifact, including singles.

    URL and 72-hour headline rules come from shared provenance. A separate exact
    body equality catches delayed copies. Explicit RSS excerpts may match their
    entire body prefix to one unambiguous full text; this is an echo heuristic.
    """
    if len({post.workspace_id for post in posts}) > 1:
        raise ValueError("mixed workspace_id")
    if not posts:
        return []

    # Repeated observations of one post_id get one vote. The tie fields ensure
    # that even equal-timestamp duplicates are independent of input order.
    by_id: dict[str, ClusterPost] = {}
    for post in posts:
        earlier = by_id.get(post.post_id)
        if earlier is None or (
            post.published_at, post.post_id, post.url or "", post.title or "",
            post.content or "", post.source_id,
        ) < (
            earlier.published_at, earlier.post_id, earlier.url or "",
            earlier.title or "", earlier.content or "", earlier.source_id,
        ):
            by_id[post.post_id] = post
    unique = sorted(by_id.values(), key=lambda post: (post.published_at, post.post_id))
    parent = {post.post_id: post.post_id for post in unique}

    def find(post_id: str) -> str:
        while parent[post_id] != post_id:
            parent[post_id] = parent[parent[post_id]]
            post_id = parent[post_id]
        return post_id

    def union(left: str, right: str) -> None:
        left_root, right_root = find(left), find(right)
        if left_root != right_root:
            parent[max(left_root, right_root)] = min(left_root, right_root)

    provenance = [ProvenancePost(
        post_id=post.post_id, source_id=post.source_id,
        published_at=post.published_at, url=post.url, title=post.title,
    ) for post in unique]
    for group in exact_artifact_groups(provenance):
        origin = group[0].post_id
        for echo in group[1:]:
            union(origin, echo.post_id)

    by_long_text: dict[tuple[tuple[str, ...], tuple[str, ...]], str] = {}
    by_title: dict[tuple[str, ...], list[tuple[str, tuple[str, ...], bool]]] = {}
    for post in unique:
        title_tokens = _tokens(post.title)
        if len(title_tokens) < 8:
            continue
        body_tokens = _tokens(post.content)
        truncated = False
        for marker in _TRUNCATION_MARKERS:
            if body_tokens[-len(marker):] == marker:
                body_tokens = body_tokens[:-len(marker)]
                truncated = True
                break
        if len(body_tokens) < 100:
            continue
        key = (title_tokens, body_tokens)
        first = by_long_text.setdefault(key, post.post_id)
        union(first, post.post_id)
        by_title.setdefault(title_tokens, []).append((post.post_id, body_tokens, truncated))

    for observations in by_title.values():
        for post_id, excerpt, truncated in observations:
            if not truncated:
                continue
            full_matches = {
                body: other_id for other_id, body, is_excerpt in observations
                if not is_excerpt and len(body) >= len(excerpt) and body[:len(excerpt)] == excerpt
            }
            # Одинаковое вступление двух разных статей не доказывает общий артефакт.
            if len(full_matches) == 1:
                union(post_id, next(iter(full_matches.values())))

    buckets: dict[str, list[ClusterPost]] = {}
    for post in unique:
        buckets.setdefault(find(post.post_id), []).append(post)
    return sorted(buckets.values(), key=lambda group: (group[0].published_at, group[0].post_id))
