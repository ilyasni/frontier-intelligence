from __future__ import annotations

import json
import logging
import math
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from shared.config import get_settings
from shared.provenance import (
    IndependenceMetrics,
    ProvenancePost,
    compute_independence_score,
    echo_edges,
    exact_artifact_groups,
    independence_metrics,
)
from worker.integrations.qdrant_client import QdrantFrontierClient
from worker.services.clustering_math import (
    bucket_start as _bucket_start,
    centroid as _centroid,
    cosine as _cos,
    digest as _digest,
    freshness as _freshness,
    jaccard as _jaccard,
    json_ready as _json_ready,
    terms as _terms,
)
from worker.services.missing_signals import run_missing_signals_analysis
from worker.services.design_practice_gate import candidate_documents, evaluate_candidates
from worker.services.design_practice import VERSION as PRACTICE_VERSION
from worker.services.source_diversity import artifact_source_balance
from worker.services.subgroup_identity import assign_subgroup_identities
from worker.services.subgroup_retirement import retire_subgroup_parents
from worker.services.trend_artifacts import independent_artifact_groups
from worker.services.trend_subgroups import coherent_candidates
from worker.services.trend_revalidation import retract_trends, sync_retracted_trends

try:
    import numpy as np
except Exception:  # pragma: no cover - provided transitively (fastembed/onnxruntime) in worker/admin images
    np = None

logger = logging.getLogger(__name__)

# Width of the band around the similarity threshold within which the vectorized
# (matmul) cosine is re-decided with the exact pure-Python cosine. matmul uses a
# different float summation order than the sequential pure-Python sum, so values can
# differ by ~1e-13; this band (≫ that error) guarantees the vectorized edge set is
# identical to the pure-Python path. See _components_np / _components_py.
_COMPONENT_COSINE_EPS = 1e-9

# Byte budget for a single B×N intermediate in the blocked cosine pass (_components_np).
# The pass keeps ~4 such arrays alive at once, so the real peak is a small multiple of
# this — but constant in n, which is the whole point: the previous full-matrix form
# materialized ~8 dense n×n arrays and memcg-OOM-killed signal analysis on the largest
# workspace once n crossed a few thousand semantic clusters.
_COMPONENT_BLOCK_BYTES = 32 * 1024 * 1024

# Smallest labelled category that may produce an accuracy. The shipped set until
# 2026-08-16 held ONE pair per category, so each accuracy could only ever read 0.0 or
# 1.0 — a number with no middle is not a measurement. Below this floor the pair count
# is still recorded (so the gap is visible) but no accuracy is emitted: a 95% interval
# on a rate from n<30 is wider than ±18pp, which no threshold could act on.
_GOLDEN_MIN_PAIRS = 30


@dataclass
class ClusterPost:
    post_id: str
    workspace_id: str
    source_id: str
    content: str
    published_at: datetime
    relevance_score: float
    source_score: float
    tags: list[str]
    title: str
    url: str
    vector: list[float]


_APRIL_FOOLS_CUES = (
    "april fool",
    "april fools",
    "1 april",
    "1st april",
    "first of april",
    "prank",
    "joke",
    "gotcha",
    "satire",
    "satirical",
    "hoax",
    "шутка",
    "розыгрыш",
    "первоапрель",
    "1 апреля",
    "первое апреля",
    "сатира",
)


def _cfg(value, default=None):
    if hasattr(value, "default"):
        return value.default
    return value if value is not None else default


def _merge_cluster_settings(
    base: dict[str, Any], overrides: dict[str, Any] | None
) -> dict[str, Any]:
    merged = dict(base)
    for key, value in (overrides or {}).items():
        if key in merged and value is not None:
            merged[key] = value
    return merged


def _is_april_fools_post(post: ClusterPost) -> bool:
    published = post.published_at.astimezone(UTC)
    if (published.month, published.day) not in {(4, 1), (4, 2)}:
        return False
    haystack = f"{post.title} {post.content[:800]}".lower()
    return any(cue in haystack for cue in _APRIL_FOOLS_CUES)


def _april_fools_penalty(posts: list[ClusterPost], cluster_cfg: dict[str, Any]) -> dict[str, Any]:
    if not posts or not bool(cluster_cfg.get("april_fools_guard_enabled", True)):
        return {
            "flagged_post_ids": [],
            "flagged_ratio": 0.0,
            "score_multiplier": 1.0,
            "stage_blocked": False,
        }

    flagged = [post.post_id for post in posts if _is_april_fools_post(post)]
    ratio = round(len(flagged) / max(len(posts), 1), 4)
    penalty = max(0.0, min(1.0, float(cluster_cfg.get("april_fools_guard_penalty", 0.45))))
    multiplier = round(max(0.0, 1.0 - ratio * penalty), 4)
    stage_blocked = ratio >= float(cluster_cfg.get("april_fools_guard_stage_block_ratio", 0.34))
    return {
        "flagged_post_ids": flagged,
        "flagged_ratio": ratio,
        "score_multiplier": multiplier,
        "stage_blocked": stage_blocked,
    }


def _top_terms(posts: list[ClusterPost], limit: int = 8) -> list[str]:
    counter: Counter[str] = Counter()
    for post in posts:
        counter.update(_terms(post.title or post.content[:400]))
    return [name for name, _ in counter.most_common(limit)]


def _connected_components(
    posts: list[ClusterPost], graph: dict[str, set[str]]
) -> list[list[ClusterPost]]:
    """Group posts into connected components of the similarity graph (DFS)."""
    by_id = {p.post_id: p for p in posts}
    seen: set[str] = set()
    groups: list[list[ClusterPost]] = []
    for post in posts:
        if post.post_id in seen:
            continue
        stack = [post.post_id]
        seen.add(post.post_id)
        ids: list[str] = []
        while stack:
            cur = stack.pop()
            ids.append(cur)
            for nxt in graph.get(cur, set()):
                if nxt not in seen:
                    seen.add(nxt)
                    stack.append(nxt)
        groups.append([by_id[i] for i in ids])
    return groups


def _components_py(
    posts: list[ClusterPost], threshold: float, max_gap_h: int
) -> list[list[ClusterPost]]:
    """Pure-Python O(n²) similarity-graph builder. Reference implementation."""
    graph: dict[str, set[str]] = defaultdict(set)
    for idx, a in enumerate(posts):
        for b in posts[idx + 1 :]:
            if a.workspace_id != b.workspace_id:
                continue
            if abs((a.published_at - b.published_at).total_seconds()) / 3600.0 > max_gap_h:
                continue
            if _cos(a.vector, b.vector) >= threshold:
                graph[a.post_id].add(b.post_id)
                graph[b.post_id].add(a.post_id)
    return _connected_components(posts, graph)


def _components_np(
    posts: list[ClusterPost], threshold: float, max_gap_h: int
) -> list[list[ClusterPost]]:
    """Vectorized equivalent of _components_py.

    Builds the similarity graph with blocked matmuls instead of the O(n²) pure-Python
    double loop. Only the *edges* are ever needed, never the whole matrix, so rows are
    processed in blocks sized to a fixed byte budget (_COMPONENT_BLOCK_BYTES): peak
    memory is constant in n rather than quadratic. The earlier full-matrix form held
    dot / denom / cos / gap_h / triu_indices / cos_pairs simultaneously — ~8 dense n×n
    arrays, 1.2 GB at n=5000 — and the memcg SIGKILL that follows raises no MemoryError,
    so the _components fallback below could never catch it.

    Produces a byte-identical edge set to _components_py: pairs are visited in the same
    row-major upper-triangle (j > i) order the previous np.triu_indices pass produced, so
    graph insertion order — and hence DFS order in _connected_components — is unchanged;
    and pairs whose vectorized cosine lands within _COMPONENT_COSINE_EPS of the threshold
    are re-decided with the exact pure-Python cosine, so matmul's differing summation
    order can never flip an edge. float64 is load-bearing: a float32 matmul errs by ~1e-6,
    which dwarfs the eps band and would silently break that equivalence.
    """
    n = len(posts)
    matrix = np.asarray([p.vector for p in posts], dtype=np.float64)
    norms = np.sqrt((matrix * matrix).sum(axis=1))
    times = np.array([p.published_at.timestamp() for p in posts], dtype=np.float64)
    workspaces = np.asarray([p.workspace_id for p in posts])
    columns = np.arange(n)
    rows_per_block = max(1, min(n, int(_COMPONENT_BLOCK_BYTES // (8 * max(n, 1)))))

    graph: dict[str, set[str]] = defaultdict(set)
    for start in range(0, n, rows_per_block):
        stop = min(start + rows_per_block, n)
        dot = matrix[start:stop] @ matrix.T
        denom = np.outer(norms[start:stop], norms)
        with np.errstate(divide="ignore", invalid="ignore"):
            cos = np.where(denom > 0.0, dot / denom, 0.0)
        # Freed before gap_h is allocated: keeps the live set at ~4 blocks, not 6.
        del dot, denom
        gap_h = np.abs(times[start:stop, None] - times[None, :]) / 3600.0
        gap_ok = (gap_h <= max_gap_h) & (columns[None, :] > columns[start:stop, None])
        gap_ok &= workspaces[start:stop, None] == workspaces[None, :]
        edge = (cos >= threshold) & gap_ok
        boundary = gap_ok & (np.abs(cos - threshold) <= _COMPONENT_COSINE_EPS)

        # np.nonzero enumerates in row-major order, so pairs arrive as (i asc, j asc) —
        # exactly the order np.triu_indices yielded for the full matrix.
        for block_i, block_j in zip(*np.nonzero(edge | boundary)):
            i = start + int(block_i)
            j = int(block_j)
            # Near-threshold pairs: defer to the exact cosine for a decision identical to
            # _components_py. (gap_ok already holds for every boundary pair.)
            connected = (
                _cos(posts[i].vector, posts[j].vector) >= threshold
                if bool(boundary[block_i, block_j])
                else True
            )
            if connected:
                graph[posts[i].post_id].add(posts[j].post_id)
                graph[posts[j].post_id].add(posts[i].post_id)
    return _connected_components(posts, graph)


def _components(
    posts: list[ClusterPost], threshold: float, max_gap_h: int
) -> list[list[ClusterPost]]:
    if np is None or len(posts) < 2:
        return _components_py(posts, threshold, max_gap_h)
    try:
        return _components_np(posts, threshold, max_gap_h)
    except Exception:
        logger.exception("vectorized _components failed; falling back to pure-Python path")
        return _components_py(posts, threshold, max_gap_h)


def _representative(posts: list[ClusterPost], centroid: list[float]) -> ClusterPost:
    counts = Counter(post.source_id for post in posts)
    best, best_score = posts[0], -1.0
    for post in posts:
        score = (
            post.relevance_score * 0.46
            + post.source_score * 0.22
            + _freshness(post.published_at) * 0.14
            + _cos(post.vector, centroid) * 0.12
            + min(len(post.tags), 5) / 5.0 * 0.06
            - max(0.0, (counts[post.source_id] - 1) * 0.03)
        )
        if score > best_score:
            best, best_score = post, score
    return best


def _coherence(posts: list[ClusterPost], centroid: list[float]) -> float:
    return (
        0.0
        if not posts or not centroid
        else sum(_cos(post.vector, centroid) for post in posts) / len(posts)
    )


def _provenance(posts: list[ClusterPost]) -> IndependenceMetrics:
    """Independence proxy over a cluster's raw member posts.

    Collapses same-artifact echoes (same canonical URL / near-identical text or title)
    so counts reflect distinct voices, not distinct feeds. Additive to raw source_count;
    see docs/provenance-independence-layer.md. distinct_originators stays None here
    (ClusterPost has no entity types) and is filled from Neo4j Concept.category later.
    """
    return independence_metrics(
        [
            ProvenancePost(
                post_id=post.post_id,
                source_id=post.source_id,
                published_at=post.published_at,
                url=post.url,
                title=post.title,
                vector=post.vector,
            )
            for post in posts
        ]
    )


def _provenance_fields(metrics: IndependenceMetrics, *, raw_source_count: int) -> dict[str, Any]:
    """Provenance fields for a cluster item; deduped count is clamped <= raw for sanity.

    single_day_spike is carried in-memory (not a column) so a later originator pass can
    recompute independence_score consistently.
    """
    return {
        "deduped_source_count": min(metrics.deduped_source_count, raw_source_count),
        "distinct_voices": metrics.distinct_voices,
        "echo_ratio": metrics.echo_ratio,
        "arrival_dispersion": metrics.arrival_dispersion,
        "distinct_originators": metrics.distinct_originators,
        "independence_score": metrics.independence_score,
        "single_day_spike": metrics.single_day_spike,
    }


def _echoes_from(
    metrics: IndependenceMetrics, posts: list[ClusterPost], workspace_id: str
) -> list[dict[str, Any]]:
    """Build ECHO_OF edge payloads (echo -> earliest origin) for a same-artifact grouping."""
    pub_by_id = {post.post_id: post.published_at for post in posts}
    return [
        {
            "workspace_id": workspace_id,
            "echo_id": edge.echo_post_id,
            "origin_id": edge.origin_post_id,
            "method": edge.method,
            "score": edge.score,
            "lag_hours": edge.lag_hours,
            "origin_first_seen": (
                pub_by_id[edge.origin_post_id].isoformat()
                if pub_by_id.get(edge.origin_post_id)
                else None
            ),
        }
        for edge in echo_edges(metrics.groups)
    ]


async def _apply_originators(
    session: AsyncSession, neo4j: Any, items: list[dict[str, Any]], table: str
) -> int:
    """Fill distinct_originators + recompute independence_score from Neo4j org/person
    concepts for already-persisted rows. Best-effort; `table` is a fixed literal."""
    clusters = [
        {
            "id": it.get("cluster_id") or it.get("signal_id"),
            "workspace_id": it["workspace_id"],
            "doc_ids": it["doc_ids"],
        }
        for it in items
        if (it.get("cluster_id") or it.get("signal_id")) and it.get("doc_ids")
    ]
    if not clusters:
        return 0
    counts = await neo4j.count_originators_batch(clusters)
    updated = 0
    for it in items:
        cid = it.get("cluster_id") or it.get("signal_id")
        originators = counts.get(cid)
        if not originators:
            continue
        score = compute_independence_score(
            deduped_source_count=int(it.get("deduped_source_count") or 0),
            distinct_originators=originators,
            echo_ratio=float(it.get("echo_ratio") or 0.0),
            arrival_dispersion=float(it.get("arrival_dispersion") or 0.0),
            single_day_spike=bool(it.get("single_day_spike")),
        )
        await session.execute(
            text(
                f"UPDATE {table} SET distinct_originators = :orig, "
                f"independence_score = :score, updated_at = NOW() WHERE id = :id"
            ),
            {"orig": originators, "score": score, "id": cid},
        )
        updated += 1
    return updated


def _trend_cluster_index_text(item: dict[str, Any]) -> str:
    doc_ids = item.get("doc_ids") or []
    doc_count = item.get("independent_artifact_count", len(doc_ids))
    source_count = int(item.get("source_count") or 0)
    keywords = [str(keyword) for keyword in (item.get("keywords") or []) if str(keyword).strip()]
    evidence_titles = [
        str(evidence.get("title") or "").strip()
        for evidence in (item.get("evidence") or [])
        if str(evidence.get("title") or "").strip()
    ]
    insight = str(item.get("insight") or "").strip() or (
        f"{doc_count} материалов из {source_count} источников."
    )
    parts = [
        str(item.get("title") or "").strip(),
        str(item.get("title_ru") or "").strip(),
        insight,
        str(item.get("opportunity") or "").strip(),
        f"Signal stage: {item.get('signal_stage') or 'stable'}",
        f"Keywords: {', '.join(keywords)}" if keywords else "",
        f"Evidence: {' | '.join(evidence_titles[:5])}" if evidence_titles else "",
    ]
    return "\n".join(part for part in parts if part)[:4000]


def _trend_cluster_index_payload(
    signal_id: str, run_id: str, item: dict[str, Any]
) -> dict[str, Any]:
    doc_ids = list(item.get("doc_ids") or [])
    doc_count = item.get("independent_artifact_count", len(doc_ids))
    source_count = int(item.get("source_count") or 0)
    return _json_ready(
        {
            "workspace_id": item["workspace_id"],
            "cluster_key": item.get("signal_key"),
            "pipeline": "stable",
            "title": item.get("title"),
            "title_ru": item.get("title_ru"),
            "insight": item.get("insight")
            or f"{doc_count} материалов из {source_count} источников.",
            "opportunity": item.get("opportunity") or "",
            "time_horizon": "near-term",
            "signal_stage": item.get("signal_stage"),
            "signal_score": float(item.get("signal_score") or 0.0),
            "burst_score": float(item.get("burst_score") or 0.0),
            "coherence": float(item.get("coherence_score") or 0.0),
            "novelty": float(item.get("novelty_score") or 0.0),
            "source_diversity_score": float(item.get("source_diversity_score") or 0.0),
            "freshness_score": float(item.get("freshness_score") or 0.0),
            "evidence_strength_score": float(item.get("evidence_strength_score") or 0.0),
            "velocity_score": float(item.get("velocity_score") or 0.0),
            "acceleration_score": float(item.get("acceleration_score") or 0.0),
            "baseline_rate": float(item.get("baseline_rate") or 0.0),
            "current_rate": float(item.get("current_rate") or 0.0),
            "change_point_count": int(item.get("change_point_count") or 0),
            "change_point_strength": float(item.get("change_point_strength") or 0.0),
            "has_recent_change_point": bool(item.get("has_recent_change_point")),
            "doc_count": doc_count,
            **({"raw_doc_count": len(doc_ids)}
               if "independent_artifact_count" in item else {}),
            "source_count": source_count,
            "deduped_source_count": item.get("deduped_source_count", 0),
            "distinct_voices": item.get("distinct_voices", 0),
            "echo_ratio": item.get("echo_ratio", 0.0),
            "arrival_dispersion": item.get("arrival_dispersion", 0.0),
            "distinct_originators": item.get("distinct_originators"),
            "independence_score": item.get("independence_score", 0.0),
            "doc_ids": doc_ids,
            "embedding_version": get_settings().gigachat_embeddings_model,
            "semantic_cluster_ids": list(item.get("semantic_cluster_ids") or []),
            "keywords": list(item.get("keywords") or []),
            "evidence": list(item.get("evidence") or []),
            "first_seen_at": item.get("first_seen_at"),
            "last_seen_at": item.get("last_seen_at"),
            "detected_at": item.get("detected_at") or datetime.now(UTC),
            "run_id": run_id,
            "index_text": _trend_cluster_index_text(item),
            "source": "postgres.trend_clusters",
            "id": signal_id,
        }
    )


def _trend_cluster_index_points(run_id: str, stable: list[dict[str, Any]]) -> list[dict[str, Any]]:
    points: list[dict[str, Any]] = []
    for item in stable:
        signal_id = str(item.get("signal_id") or "").strip()
        centroid = item.get("centroid") or []
        if not signal_id or not centroid:
            continue
        points.append(
            {
                "cluster_id": signal_id,
                "dense_vector": centroid,
                "payload": _trend_cluster_index_payload(signal_id, run_id, item),
            }
        )
    return points


async def _index_trend_clusters_in_qdrant(
    qdrant: QdrantFrontierClient,
    *,
    run_id: str,
    stable: list[dict[str, Any]],
) -> dict[str, int]:
    points = _trend_cluster_index_points(run_id, stable)
    if not points:
        return {"indexed": 0, "failed": 0, "skipped": len(stable)}
    try:
        indexed = await qdrant.upsert_trend_clusters(points)
    except Exception:
        logger.exception("Trend cluster Qdrant indexing failed for run_id=%s", run_id)
        return {"indexed": 0, "failed": len(points), "skipped": len(stable) - len(points)}
    return {
        "indexed": indexed,
        "failed": len(points) - indexed,
        "skipped": len(stable) - len(points),
    }


async def _rows(session: AsyncSession, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    result = await session.execute(text(sql), params)
    return [dict(row) for row in result.mappings().all()]


async def _fetch_posts(
    session: AsyncSession,
    workspace_id: str | None,
    window_days: int,
    limit: int,
    source_reserve: int = 0,
) -> list[dict[str, Any]]:
    where = [
        "i.embedding_status = 'done'",
        "COALESCE(p.relevance_score, 0) >= 0.6",
        "p.published_at IS NOT NULL",
    ]
    params: dict[str, Any] = {
        "window_start": datetime.now(UTC) - timedelta(days=window_days),
        "limit": limit,
        "workspace_id": workspace_id,
    }
    if workspace_id:
        where.append("p.workspace_id = :workspace_id")
    if source_reserve > 0:
        params["source_reserve"] = source_reserve
        return await _rows(
            session,
            f"""
            WITH ranked AS (
                SELECT p.id, p.workspace_id, p.source_id, p.content, p.published_at,
                       COALESCE(p.relevance_score, 0) AS relevance_score,
                       COALESCE(s.source_score, s.source_authority, 0) AS source_score,
                       COALESCE(p.tags, '[]'::jsonb) AS tags,
                       COALESCE(p.extra, '{{}}'::jsonb) AS extra,
                       ROW_NUMBER() OVER (
                           PARTITION BY p.source_id ORDER BY p.published_at DESC, p.id DESC
                       ) AS source_rank
                FROM posts p
                JOIN indexing_status i ON i.post_id = p.id
                JOIN sources s ON s.id = p.source_id
                WHERE {' AND '.join(where)} AND p.published_at >= :window_start
            )
            SELECT id, workspace_id, source_id, content, published_at,
                   relevance_score, source_score, tags, extra
            FROM ranked
            ORDER BY CASE WHEN source_rank <= :source_reserve
                          THEN source_rank ELSE :source_reserve + 1 END,
                     published_at DESC, id DESC
            LIMIT :limit
            """,
            params,
        )
    return await _rows(
        session,
        f"""
        SELECT p.id, p.workspace_id, p.source_id, p.content, p.published_at,
               COALESCE(p.relevance_score, 0) AS relevance_score,
               COALESCE(s.source_score, s.source_authority, 0) AS source_score,
               COALESCE(p.tags, '[]'::jsonb) AS tags,
               COALESCE(p.extra, '{{}}'::jsonb) AS extra
        FROM posts p
        JOIN indexing_status i ON i.post_id = p.id
        JOIN sources s ON s.id = p.source_id
        WHERE {' AND '.join(where)} AND p.published_at >= :window_start
        ORDER BY p.published_at DESC
        LIMIT :limit
        """,
        params,
    )


def _posts_from_docs(
    rows: list[dict[str, Any]], documents: list[dict[str, Any]]
) -> list[ClusterPost]:
    by_id = {row["id"]: row for row in rows}
    posts: list[ClusterPost] = []
    for doc in documents:
        payload = doc.get("payload") or {}
        row = by_id.get(payload.get("post_id"))
        if not row or not doc.get("vector"):
            continue
        extra = row.get("extra") or {}
        title = str(extra.get("title") or "")[:180] or (row["content"] or "")[:120]
        posts.append(
            ClusterPost(
                post_id=row["id"],
                workspace_id=row["workspace_id"],
                source_id=row["source_id"],
                content=row["content"] or "",
                published_at=row["published_at"],
                relevance_score=float(row.get("relevance_score") or 0.0),
                source_score=float(row.get("source_score") or 0.0),
                tags=list(row.get("tags") or []),
                title=title,
                url=str(extra.get("url") or payload.get("url") or ""),
                vector=list(doc["vector"]),
            )
        )
    return posts


async def _create_run(
    session: AsyncSession,
    workspace_id: str | None,
    thresholds: dict[str, Any],
    *,
    stage: str = "full",
) -> str:
    run_id = _digest(f"{workspace_id or 'all'}|{datetime.now(UTC).isoformat()}", "cluster-run")
    # clock_timestamp(), а не NOW(): оба конца замера обязаны быть временем
    # ВЫПОЛНЕНИЯ оператора. Полное объяснение — в докстроке _finish_run.
    await session.execute(
        text(
            """
            INSERT INTO cluster_runs (id, workspace_id, stage, status, thresholds, summary, metrics, started_at, created_at, updated_at)
            VALUES (:id, :workspace_id, :stage, 'running',
                    CAST(:thresholds AS jsonb), '{}'::jsonb, '{}'::jsonb,
                    clock_timestamp(), clock_timestamp(), clock_timestamp())
            """
        ),
        {
            "id": run_id,
            "workspace_id": workspace_id,
            "thresholds": json.dumps(thresholds),
            "stage": stage,
        },
    )
    return run_id


async def _finish_run(
    session: AsyncSession,
    run_id: str,
    status: str,
    summary: dict[str, Any],
    metrics: dict[str, Any],
) -> None:
    """Закрыть строку прогона. Время — clock_timestamp(), а не NOW().

    NOW() в PostgreSQL — синоним transaction_timestamp(): он возвращает момент
    НАЧАЛА транзакции и не меняется до её конца, сколько бы та ни длилась.
    Прогон делает всю работу внутри одной длинной транзакции (для
    signal-analysis она открывается на первом запросе _load_semantic_state,
    сразу после commit'а _create_run), поэтому finished_at = NOW() записывал
    время, когда транзакция ТОЛЬКО открылась, — то есть почти started_at.

    Замер 16.08.2026: прогон signal-analysis у disruption шёл ~13 минут
    (процесс в контейнере admin: 13:27 → ~13:40), а в таблице
    finished_at - started_at = 00:00:00.009907. У пяти последних успешных
    прогонов — 0.0099 / 0.0134 / 0.0117 / 0.0090 / 0.0065 с. updated_at
    обходным путём не был: он писался тем же NOW() в том же UPDATE и совпадал
    с finished_at до микросекунды.

    У stage='full' цифра была не нелепой, а правдоподобной (например 00:09:28)
    и оттого опаснее: там есть промежуточный commit после _replace_signal_series,
    транзакция с _finish_run открывалась позже, и в замер попадала только фаза
    семантической кластеризации — ровно без той фазы signal-analysis, которая
    и падала по OOM.

    Что считается теперь: от INSERT'а строки до этого UPDATE'а. Индексация
    трендов в Qdrant идёт уже после commit'а и в длительность не входит.

    Строки, закрытые до 16.08.2026, неисправимы — они помечены
    summary.duration_unmeasured (миграция 20260816_cluster_runs_duration.sql).
    """
    await session.execute(
        text(
            """
            UPDATE cluster_runs
            SET status = :status, summary = CAST(:summary AS jsonb), metrics = CAST(:metrics AS jsonb),
                finished_at = clock_timestamp(), updated_at = clock_timestamp()
            WHERE id = :id
            """
        ),
        {
            "id": run_id,
            "status": status,
            "summary": json.dumps(summary),
            "metrics": json.dumps(metrics),
        },
    )


async def _mark_run_failed(
    session: AsyncSession,
    run_id: str,
    workspace_id: str | None,
    exc: BaseException,
) -> None:
    """Записать status='error' так, чтобы это не могло замаскировать первопричину.

    Если исключение пришло от БД, транзакция сессии уже в aborted-состоянии и любой
    следующий execute() падает с InFailedSQLTransactionError. Без rollback запись
    статуса проваливалась гарантированно: исходное исключение подменялось, `raise`
    не выполнялся, прогон навсегда оставался в 'running'. Так отказ аналитики
    2026-07-31..08-02 прошёл незамеченным 54 часа — 93 осиротевшие строки, ни одной
    'error' и APScheduler, рапортующий "executed successfully".

    Сбой самой этой записи наружу не пробрасывается: вызывающий код обязан сделать
    `raise` исходного исключения, и подменять его нельзя.
    """
    try:
        await session.rollback()
        await _finish_run(
            session,
            run_id,
            "error",
            {
                "workspace_id": workspace_id,
                "error_type": type(exc).__name__,
                "error": str(exc)[:2000],
            },
            {},
        )
        await session.commit()
    except Exception:
        logger.exception(
            "Не удалось записать status='error' для run_id=%s workspace=%s; "
            "первопричина залогирована выше",
            run_id,
            workspace_id,
        )


async def _existing(
    session: AsyncSession,
    table: str,
    workspace_id: str | None,
    age_hours: int,
    *,
    columns: str = "*",
) -> list[dict[str, Any]]:
    """Rows of `table` detected within `age_hours`, newest first.

    `columns` exists because the default `*` is expensive where it is not needed: the
    trend/signal tables carry several wide jsonb columns (evidence, explainability,
    keywords) and the 30-day window holds ~30k rows, none of whose payload the caller
    reads. `columns` is a code-supplied SQL fragment, never user input.
    """
    return await _rows(
        session,
        f"""
        SELECT {columns} FROM {table}
        WHERE detected_at >= NOW() - make_interval(hours => :age_hours)
          AND (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text))
        ORDER BY detected_at DESC
        """,
        {"workspace_id": workspace_id, "age_hours": age_hours},
    )


async def _existing_for_subgroups(
    session: AsyncSession,
    table: str,
    workspace_id: str,
    processed_doc_ids: set[str],
    *,
    columns: str,
) -> list[dict[str, Any]]:
    """Prior rows touching this exact cohort, regardless of detection age."""
    if table not in {"trend_clusters", "emerging_signals"}:
        raise ValueError("unsupported signal table")
    if not processed_doc_ids:
        return []
    key_column = "cluster_key" if table == "trend_clusters" else "signal_key"
    counterpart = "emerging_signals" if table == "trend_clusters" else "trend_clusters"
    counterpart_key = "signal_key" if table == "trend_clusters" else "cluster_key"
    rows = await _rows(
        session,
        f"""
        SELECT {columns} FROM {table}
        WHERE workspace_id = :workspace_id
          AND (
              doc_ids ?| CAST(:doc_ids AS text[])
              OR {key_column} IN (
                  SELECT {counterpart_key} FROM {counterpart}
                  WHERE workspace_id = :workspace_id
                    AND doc_ids ?| CAST(:doc_ids AS text[])
              )
          )
        ORDER BY detected_at DESC
        """,
        {"workspace_id": workspace_id, "doc_ids": sorted(processed_doc_ids)},
    )
    for row in rows:
        row["_subgroup_alias_overlap"] = not bool(
            processed_doc_ids.intersection(row.get("doc_ids") or [])
        )
    return rows


async def _cluster_settings(session: AsyncSession, workspace_id: str | None) -> dict[str, Any]:
    settings = get_settings()
    base = {
        "semantic_cluster_max_posts": int(_cfg(settings.semantic_cluster_max_posts, 400)),
        "semantic_cluster_source_reserve": 0,
        "trend_cluster_source_diversity_mode": "legacy",
        "trend_cluster_subgroup_mode": "legacy",
        "trend_cluster_subgroup_auto_promote": False,
        "trend_cluster_practice_verification": "disabled",
        "trend_cluster_practice_max_per_run": 20,
        "trend_cluster_practice_max_seconds": 240,
        "trend_cluster_require_pairwise_cohesion": False,
        "semantic_cluster_window_days": int(_cfg(settings.semantic_cluster_window_days, 7)),
        "semantic_dedupe_similarity_threshold": float(
            _cfg(settings.semantic_dedupe_similarity_threshold, 0.92)
        ),
        "semantic_dedupe_max_gap_hours": int(_cfg(settings.semantic_dedupe_max_gap_hours, 96)),
        "semantic_merge_enabled": bool(_cfg(settings.semantic_merge_enabled, True)),
        "semantic_merge_similarity_threshold": float(
            _cfg(settings.semantic_merge_similarity_threshold, 0.78)
        ),
        "semantic_merge_title_overlap_threshold": float(
            _cfg(settings.semantic_merge_title_overlap_threshold, 0.4)
        ),
        "semantic_merge_concept_overlap_threshold": float(
            _cfg(settings.semantic_merge_concept_overlap_threshold, 0.5)
        ),
        "semantic_merge_max_gap_hours": int(_cfg(settings.semantic_merge_max_gap_hours, 168)),
        "semantic_cluster_cooling_hours": int(_cfg(settings.semantic_cluster_cooling_hours, 48)),
        "semantic_cluster_archive_hours": int(
            _cfg(settings.semantic_cluster_archive_hours, 24 * 14)
        ),
        "trend_cluster_similarity_threshold": float(
            _cfg(settings.trend_cluster_similarity_threshold, 0.87)
        ),
        "trend_cluster_max_gap_hours": int(_cfg(settings.trend_cluster_max_gap_hours, 24 * 30)),
        "trend_cluster_window_days": int(_cfg(settings.trend_cluster_window_days, 30)),
        "trend_cluster_min_semantic_clusters": int(
            _cfg(settings.trend_cluster_min_semantic_clusters, 2)
        ),
        "trend_cluster_min_docs": int(_cfg(settings.trend_cluster_min_docs, 4)),
        "trend_cluster_stable_threshold": float(
            _cfg(settings.trend_cluster_stable_threshold, 0.58)
        ),
        "trend_cluster_emerging_threshold": float(
            _cfg(settings.trend_cluster_emerging_threshold, 0.42)
        ),
        "trend_cluster_min_source_diversity": float(
            _cfg(settings.trend_cluster_min_source_diversity, 0.2)
        ),
        "cluster_min_evidence_count": int(_cfg(settings.cluster_min_evidence_count, 2)),
        "signal_short_window_hours": int(_cfg(settings.signal_short_window_hours, 24)),
        "signal_analysis_window_days": int(_cfg(settings.signal_analysis_window_days, 3)),
        "signal_baseline_window_days": int(_cfg(settings.signal_baseline_window_days, 14)),
        "signal_velocity_weight": float(_cfg(settings.signal_velocity_weight, 0.14)),
        "signal_acceleration_weight": float(_cfg(settings.signal_acceleration_weight, 0.1)),
        "change_point_min_size": int(_cfg(settings.change_point_min_size, 2)),
        "change_point_recent_hours": int(_cfg(settings.change_point_recent_hours, 48)),
        "persist_weak_signals": bool(_cfg(settings.persist_weak_signals, True)),
        "weak_signal_min_score": float(_cfg(settings.weak_signal_min_score, 0.42)),
        "weak_signal_min_confidence": float(_cfg(settings.weak_signal_min_confidence, 0.52)),
        "weak_signal_min_source_diversity": float(
            _cfg(settings.weak_signal_min_source_diversity, 0.2)
        ),
        "weak_signal_min_source_count": int(_cfg(settings.weak_signal_min_source_count, 1)),
        "signal_min_source_count": int(_cfg(settings.signal_min_source_count, 1)),
        "april_fools_guard_enabled": bool(_cfg(settings.april_fools_guard_enabled, True)),
        "april_fools_guard_penalty": float(_cfg(settings.april_fools_guard_penalty, 0.45)),
        "april_fools_guard_stage_block_ratio": float(
            _cfg(settings.april_fools_guard_stage_block_ratio, 0.34)
        ),
    }
    if not workspace_id:
        return base
    row = (
        (
            await session.execute(
                text("SELECT COALESCE(extra, '{}'::jsonb) AS extra FROM workspaces WHERE id = :id"),
                {"id": workspace_id},
            )
        )
        .mappings()
        .first()
    )
    extra = dict(row or {}).get("extra") or {}
    if isinstance(extra, str):
        try:
            extra = json.loads(extra)
        except Exception:
            extra = {}
    return _merge_cluster_settings(base, (extra or {}).get("cluster_analysis") or {})


def _semantic_identity(
    group: list[ClusterPost],
    representative: ClusterPost,
    top_concepts: list[str],
    existing_clusters: list[dict[str, Any]],
) -> tuple[str, str | None, list[str]]:
    doc_ids = {post.post_id for post in group}
    rep_terms = set(_terms(representative.title))
    best_key, best_id, best_score = "", None, 0.0
    related: set[str] = set()
    for existing in existing_clusters:
        if existing.get("workspace_id") != representative.workspace_id:
            continue
        existing_doc_ids = set(existing.get("doc_ids") or [])
        title_terms = set(_terms(existing.get("title") or ""))
        overlap = len(doc_ids & existing_doc_ids)
        title_overlap = len(rep_terms & title_terms) / max(len(rep_terms | title_terms), 1)
        concept_overlap = len(set(top_concepts) & set(existing.get("top_concepts") or [])) / max(
            len(set(top_concepts) | set(existing.get("top_concepts") or [])), 1
        )
        score = overlap * 0.65 + title_overlap * 0.2 + concept_overlap * 0.15
        if overlap > 0 or score >= 0.35:
            related.add(existing["id"])
        if score > best_score:
            best_score, best_key, best_id = score, existing.get("cluster_key") or "", existing["id"]
    if best_id and best_score >= 0.35:
        return best_key, best_id, sorted(related)
    signature = "|".join(
        [
            representative.workspace_id,
            representative.source_id,
            " ".join(_terms(representative.title))[:120],
            ",".join(sorted(top_concepts[:4])),
        ]
    )
    return _digest(signature, representative.workspace_id), None, sorted(related)


async def _upsert_semantic(
    session: AsyncSession, run_id: str, item: dict[str, Any], existing_id: str | None
) -> str:
    cluster_id = existing_id or _digest(item["cluster_key"], "semantic")
    await session.execute(
        text(
            """
            INSERT INTO semantic_clusters (
                id, workspace_id, cluster_key, title, representative_post_id, post_count, source_count,
                deduped_source_count, distinct_voices, echo_ratio, arrival_dispersion, distinct_originators, independence_score,
                doc_ids, source_ids, top_concepts, evidence, representative_evidence, related_cluster_ids,
                lifecycle_state, avg_relevance, avg_source_score, freshness_score, coherence_score, explainability,
                time_window, embedding_version, first_seen_at, last_seen_at, detected_at, created_at, updated_at
            ) VALUES (
                :id, :workspace_id, :cluster_key, :title, :representative_post_id, :post_count, :source_count,
                :deduped_source_count, :distinct_voices, :echo_ratio, :arrival_dispersion, :distinct_originators, :independence_score,
                CAST(:doc_ids AS jsonb), CAST(:source_ids AS jsonb), CAST(:top_concepts AS jsonb), CAST(:evidence AS jsonb),
                CAST(:representative_evidence AS jsonb), CAST(:related_cluster_ids AS jsonb), :lifecycle_state,
                :avg_relevance, :avg_source_score, :freshness_score, :coherence_score, CAST(:explainability AS jsonb),
                :time_window, :embedding_version, :first_seen_at, :last_seen_at, NOW(), NOW(), NOW()
            ) ON CONFLICT (id) DO UPDATE SET
                cluster_key = EXCLUDED.cluster_key, title = EXCLUDED.title, representative_post_id = EXCLUDED.representative_post_id,
                post_count = EXCLUDED.post_count, source_count = EXCLUDED.source_count,
                deduped_source_count = EXCLUDED.deduped_source_count, distinct_voices = EXCLUDED.distinct_voices,
                echo_ratio = EXCLUDED.echo_ratio, arrival_dispersion = EXCLUDED.arrival_dispersion,
                distinct_originators = EXCLUDED.distinct_originators, independence_score = EXCLUDED.independence_score,
                doc_ids = EXCLUDED.doc_ids,
                source_ids = EXCLUDED.source_ids, top_concepts = EXCLUDED.top_concepts, evidence = EXCLUDED.evidence,
                representative_evidence = EXCLUDED.representative_evidence, related_cluster_ids = EXCLUDED.related_cluster_ids,
                lifecycle_state = EXCLUDED.lifecycle_state, avg_relevance = EXCLUDED.avg_relevance,
                avg_source_score = EXCLUDED.avg_source_score, freshness_score = EXCLUDED.freshness_score,
                coherence_score = EXCLUDED.coherence_score, explainability = EXCLUDED.explainability,
                embedding_version = EXCLUDED.embedding_version,
                first_seen_at = LEAST(semantic_clusters.first_seen_at, EXCLUDED.first_seen_at),
                last_seen_at = GREATEST(semantic_clusters.last_seen_at, EXCLUDED.last_seen_at),
                detected_at = NOW(), updated_at = NOW()
            """
        ),
        {
            "id": cluster_id,
            "workspace_id": item["workspace_id"],
            "cluster_key": item["cluster_key"],
            "title": item["title"],
            "representative_post_id": item["representative_post_id"],
            "post_count": item["post_count"],
            "source_count": item["source_count"],
            "deduped_source_count": item.get("deduped_source_count", 0),
            "distinct_voices": item.get("distinct_voices", 0),
            "echo_ratio": item.get("echo_ratio", 0.0),
            "arrival_dispersion": item.get("arrival_dispersion", 0.0),
            "distinct_originators": item.get("distinct_originators"),
            "independence_score": item.get("independence_score", 0.0),
            "doc_ids": json.dumps(item["doc_ids"]),
            "source_ids": json.dumps(item["source_ids"]),
            "top_concepts": json.dumps(item["top_concepts"]),
            "evidence": json.dumps(item["evidence"]),
            "representative_evidence": json.dumps(item["representative_evidence"]),
            "related_cluster_ids": json.dumps(item["related_cluster_ids"]),
            "lifecycle_state": item["lifecycle_state"],
            "avg_relevance": item["avg_relevance"],
            "avg_source_score": item["avg_source_score"],
            "freshness_score": item["freshness_score"],
            "coherence_score": item["coherence_score"],
            "explainability": json.dumps({**item["explainability"], "run_id": run_id}),
            "time_window": "7d",
            "embedding_version": get_settings().gigachat_embeddings_model,
            "first_seen_at": item["first_seen_at"],
            "last_seen_at": item["last_seen_at"],
        },
    )
    await session.execute(
        text(
            "UPDATE posts SET semantic_cluster_id = :cluster_id, updated_at = NOW() WHERE id = ANY(:doc_ids)"
        ),
        {"cluster_id": cluster_id, "doc_ids": item["doc_ids"]},
    )
    return cluster_id


async def _upsert_signal(
    session: AsyncSession, table: str, run_id: str, item: dict[str, Any]
) -> str:
    if table == "trend_clusters":
        signal_id = item.get("existing_id") or _digest(item["signal_key"], "trend")
        result = await session.execute(
            text(
                """
                INSERT INTO trend_clusters (
                    id, workspace_id, cluster_key, pipeline, title, title_ru, insight, opportunity, time_horizon,
                    burst_score, coherence, novelty, source_diversity_score, freshness_score, evidence_strength_score,
                    velocity_score, acceleration_score, baseline_rate, current_rate, change_point_count,
                    change_point_strength, has_recent_change_point, signal_score, signal_stage, doc_count,
                    source_count, deduped_source_count, distinct_voices, echo_ratio, arrival_dispersion, distinct_originators, independence_score,
                    doc_ids, semantic_cluster_ids, keywords, explainability, category,
                    detected_at, created_at, updated_at
                ) VALUES (
                    :id, :workspace_id, :cluster_key, 'stable', :title, :title_ru, :insight, :opportunity, :time_horizon,
                    :burst_score, :coherence, :novelty, :source_diversity_score, :freshness_score, :evidence_strength_score,
                    :velocity_score, :acceleration_score, :baseline_rate, :current_rate, :change_point_count,
                    :change_point_strength, :has_recent_change_point, :signal_score, :signal_stage, :doc_count, :source_count,
                    :deduped_source_count, :distinct_voices, :echo_ratio, :arrival_dispersion, :distinct_originators, :independence_score, CAST(:doc_ids AS jsonb),
                    CAST(:semantic_cluster_ids AS jsonb), CAST(:keywords AS jsonb), CAST(:explainability AS jsonb),
                    NULL, NOW(), NOW(), NOW()
                ) ON CONFLICT (workspace_id, cluster_key) DO UPDATE SET
                    pipeline = EXCLUDED.pipeline,
                    cluster_key = EXCLUDED.cluster_key, title = EXCLUDED.title, title_ru = EXCLUDED.title_ru,
                    insight = EXCLUDED.insight,
                    opportunity = EXCLUDED.opportunity, time_horizon = EXCLUDED.time_horizon, burst_score = EXCLUDED.burst_score,
                    coherence = EXCLUDED.coherence, novelty = EXCLUDED.novelty, source_diversity_score = EXCLUDED.source_diversity_score,
                    freshness_score = EXCLUDED.freshness_score, evidence_strength_score = EXCLUDED.evidence_strength_score,
                    velocity_score = EXCLUDED.velocity_score, acceleration_score = EXCLUDED.acceleration_score,
                    baseline_rate = EXCLUDED.baseline_rate, current_rate = EXCLUDED.current_rate,
                    change_point_count = EXCLUDED.change_point_count, change_point_strength = EXCLUDED.change_point_strength,
                    has_recent_change_point = EXCLUDED.has_recent_change_point,
                    signal_score = EXCLUDED.signal_score, signal_stage = EXCLUDED.signal_stage, doc_count = EXCLUDED.doc_count,
                    source_count = EXCLUDED.source_count,
                    deduped_source_count = EXCLUDED.deduped_source_count, distinct_voices = EXCLUDED.distinct_voices,
                    echo_ratio = EXCLUDED.echo_ratio, arrival_dispersion = EXCLUDED.arrival_dispersion,
                    distinct_originators = EXCLUDED.distinct_originators, independence_score = EXCLUDED.independence_score,
                    doc_ids = EXCLUDED.doc_ids, semantic_cluster_ids = EXCLUDED.semantic_cluster_ids,
                    keywords = EXCLUDED.keywords, explainability = EXCLUDED.explainability, detected_at = NOW(), updated_at = NOW()
                RETURNING id
                """
            ),
            {
                "id": signal_id,
                "workspace_id": item["workspace_id"],
                "cluster_key": item["signal_key"],
                "title": item["title"],
                "title_ru": item.get("title_ru"),
                "insight": item.get("insight")
                or f"{item.get('independent_artifact_count', len(item['doc_ids']))} материалов из {item['source_count']} источников.",
                "opportunity": item.get("opportunity") or "",
                "time_horizon": "near-term",
                "burst_score": item["burst_score"],
                "coherence": item["coherence_score"],
                "novelty": item["novelty_score"],
                "source_diversity_score": item["source_diversity_score"],
                "freshness_score": item["freshness_score"],
                "evidence_strength_score": item["evidence_strength_score"],
                "velocity_score": item["velocity_score"],
                "acceleration_score": item["acceleration_score"],
                "baseline_rate": item["baseline_rate"],
                "current_rate": item["current_rate"],
                "change_point_count": item["change_point_count"],
                "change_point_strength": item["change_point_strength"],
                "has_recent_change_point": item["has_recent_change_point"],
                "signal_score": item["signal_score"],
                "signal_stage": item["signal_stage"],
                "doc_count": item.get("independent_artifact_count", len(item["doc_ids"])),
                "source_count": item["source_count"],
                "deduped_source_count": item.get("deduped_source_count", 0),
                "distinct_voices": item.get("distinct_voices", 0),
                "echo_ratio": item.get("echo_ratio", 0.0),
                "arrival_dispersion": item.get("arrival_dispersion", 0.0),
                "distinct_originators": item.get("distinct_originators"),
                "independence_score": item.get("independence_score", 0.0),
                "doc_ids": json.dumps(item["doc_ids"]),
                "semantic_cluster_ids": json.dumps(item["semantic_cluster_ids"]),
                "keywords": json.dumps(item["keywords"]),
                "explainability": json.dumps({**item["explainability"], "run_id": run_id}),
            },
        )
        return result.scalar_one()
    signal_id = item.get("existing_id") or _digest(item["signal_key"], "emerging")
    result = await session.execute(
        text(
            """
            INSERT INTO emerging_signals (
                id, workspace_id, signal_key, title, signal_stage, signal_score, confidence,
                velocity_score, acceleration_score, baseline_rate, current_rate, change_point_count,
                change_point_strength, has_recent_change_point, supporting_semantic_cluster_ids, doc_ids, source_ids, source_count,
                deduped_source_count, distinct_voices, echo_ratio, arrival_dispersion, distinct_originators, independence_score, keywords, evidence,
                explainability, recommended_watch_action, detected_at, first_seen_at, last_seen_at, created_at, updated_at
            ) VALUES (
                :id, :workspace_id, :signal_key, :title, :signal_stage, :signal_score, :confidence,
                :velocity_score, :acceleration_score, :baseline_rate, :current_rate, :change_point_count,
                :change_point_strength, :has_recent_change_point, CAST(:semantic_cluster_ids AS jsonb), CAST(:doc_ids AS jsonb), CAST(:source_ids AS jsonb), :source_count,
                :deduped_source_count, :distinct_voices, :echo_ratio, :arrival_dispersion, :distinct_originators, :independence_score,
                CAST(:keywords AS jsonb), CAST(:evidence AS jsonb), CAST(:explainability AS jsonb), :recommended_watch_action,
                NOW(), :first_seen_at, :last_seen_at, NOW(), NOW()
            ) ON CONFLICT (workspace_id, signal_key) DO UPDATE SET
                signal_key = EXCLUDED.signal_key, title = EXCLUDED.title, signal_stage = EXCLUDED.signal_stage,
                signal_score = EXCLUDED.signal_score, confidence = EXCLUDED.confidence,
                velocity_score = EXCLUDED.velocity_score, acceleration_score = EXCLUDED.acceleration_score,
                baseline_rate = EXCLUDED.baseline_rate, current_rate = EXCLUDED.current_rate,
                change_point_count = EXCLUDED.change_point_count, change_point_strength = EXCLUDED.change_point_strength,
                has_recent_change_point = EXCLUDED.has_recent_change_point,
                supporting_semantic_cluster_ids = EXCLUDED.supporting_semantic_cluster_ids, doc_ids = EXCLUDED.doc_ids,
                source_ids = EXCLUDED.source_ids, source_count = EXCLUDED.source_count,
                deduped_source_count = EXCLUDED.deduped_source_count, distinct_voices = EXCLUDED.distinct_voices,
                echo_ratio = EXCLUDED.echo_ratio, arrival_dispersion = EXCLUDED.arrival_dispersion,
                distinct_originators = EXCLUDED.distinct_originators, independence_score = EXCLUDED.independence_score,
                keywords = EXCLUDED.keywords,
                evidence = EXCLUDED.evidence, explainability = EXCLUDED.explainability,
                recommended_watch_action = EXCLUDED.recommended_watch_action, detected_at = NOW(),
                first_seen_at = LEAST(emerging_signals.first_seen_at, EXCLUDED.first_seen_at),
                last_seen_at = GREATEST(emerging_signals.last_seen_at, EXCLUDED.last_seen_at), updated_at = NOW()
            RETURNING id
            """
        ),
        {
            "id": signal_id,
            "workspace_id": item["workspace_id"],
            "signal_key": item["signal_key"],
            "title": item["title"],
            "signal_stage": item["signal_stage"],
            "signal_score": item["signal_score"],
            "confidence": item["confidence"],
            "velocity_score": item["velocity_score"],
            "acceleration_score": item["acceleration_score"],
            "baseline_rate": item["baseline_rate"],
            "current_rate": item["current_rate"],
            "change_point_count": item["change_point_count"],
            "change_point_strength": item["change_point_strength"],
            "has_recent_change_point": item["has_recent_change_point"],
            "semantic_cluster_ids": json.dumps(item["semantic_cluster_ids"]),
            "doc_ids": json.dumps(item["doc_ids"]),
            "source_ids": json.dumps(item["source_ids"]),
            "source_count": item["source_count"],
            "deduped_source_count": item.get("deduped_source_count", 0),
            "distinct_voices": item.get("distinct_voices", 0),
            "echo_ratio": item.get("echo_ratio", 0.0),
            "arrival_dispersion": item.get("arrival_dispersion", 0.0),
            "distinct_originators": item.get("distinct_originators"),
            "independence_score": item.get("independence_score", 0.0),
            "keywords": json.dumps(item["keywords"]),
            "evidence": json.dumps(item["evidence"]),
            "explainability": json.dumps({**item["explainability"], "run_id": run_id}),
            "recommended_watch_action": item["recommended_watch_action"],
            "first_seen_at": item["first_seen_at"],
            "last_seen_at": item["last_seen_at"],
        },
    )
    return result.scalar_one()


def _series_rows_for_posts(
    *,
    workspace_id: str,
    entity_kind: str,
    entity_id: str,
    posts: list[ClusterPost],
    bucket_hours: int,
) -> list[dict[str, Any]]:
    buckets: dict[datetime, list[ClusterPost]] = defaultdict(list)
    for post in posts:
        buckets[_bucket_start(post.published_at, bucket_hours)].append(post)
    rows: list[dict[str, Any]] = []
    for window_start, bucket_posts in sorted(buckets.items()):
        window_end = window_start + timedelta(hours=bucket_hours)
        rows.append(
            {
                "id": _digest(
                    f"{workspace_id}|{entity_kind}|{entity_id}|{window_start.isoformat()}", "series"
                ),
                "workspace_id": workspace_id,
                "entity_kind": entity_kind,
                "entity_id": entity_id,
                "window_start": window_start,
                "window_end": window_end,
                "doc_count": len(bucket_posts),
                "source_count": len({post.source_id for post in bucket_posts}),
                "avg_relevance": round(
                    sum(post.relevance_score for post in bucket_posts) / max(len(bucket_posts), 1),
                    4,
                ),
                "avg_source_score": round(
                    sum(post.source_score for post in bucket_posts) / max(len(bucket_posts), 1), 4
                ),
                "freshness_score": round(
                    max(_freshness(post.published_at) for post in bucket_posts), 4
                ),
                "window_rate": round(len(bucket_posts) / max(bucket_hours, 1), 6),
                "metadata_json": {
                    "post_ids": [post.post_id for post in bucket_posts],
                    "source_ids": sorted({post.source_id for post in bucket_posts}),
                },
            }
        )
    return rows


async def _replace_signal_series(
    session: AsyncSession,
    *,
    workspace_id: str,
    entity_kind: str,
    rows: list[dict[str, Any]],
) -> None:
    entity_ids = sorted({str(row["entity_id"]) for row in rows})
    if entity_ids:
        await session.execute(
            text(
                """
                DELETE FROM signal_time_series
                WHERE workspace_id = :workspace_id
                  AND entity_kind = :entity_kind
                  AND entity_id = ANY(:entity_ids)
                """
            ),
            {"workspace_id": workspace_id, "entity_kind": entity_kind, "entity_ids": entity_ids},
        )
    for row in rows:
        await session.execute(
            text(
                """
                INSERT INTO signal_time_series (
                    id, workspace_id, entity_kind, entity_id, window_start, window_end,
                    doc_count, source_count, avg_relevance, avg_source_score, freshness_score,
                    window_rate, metadata_json, created_at, updated_at
                ) VALUES (
                    :id, :workspace_id, :entity_kind, :entity_id, :window_start, :window_end,
                    :doc_count, :source_count, :avg_relevance, :avg_source_score, :freshness_score,
                    :window_rate, CAST(:metadata_json AS jsonb), NOW(), NOW()
                )
                ON CONFLICT (workspace_id, entity_kind, entity_id, window_start, window_end) DO UPDATE SET
                    doc_count = EXCLUDED.doc_count,
                    source_count = EXCLUDED.source_count,
                    avg_relevance = EXCLUDED.avg_relevance,
                    avg_source_score = EXCLUDED.avg_source_score,
                    freshness_score = EXCLUDED.freshness_score,
                    window_rate = EXCLUDED.window_rate,
                    metadata_json = EXCLUDED.metadata_json,
                    updated_at = NOW()
                """
            ),
            {**row, "metadata_json": json.dumps(row["metadata_json"])},
        )


async def _load_series(
    session: AsyncSession,
    *,
    workspace_id: str | None,
    entity_kind: str,
    entity_ids: list[str],
) -> dict[str, list[dict[str, Any]]]:
    if not entity_ids:
        return {}
    rows = await _rows(
        session,
        """
        SELECT
            entity_id,
            window_start,
            window_end,
            doc_count,
            source_count,
            avg_relevance,
            avg_source_score,
            freshness_score,
            window_rate,
            COALESCE(metadata_json, '{}'::jsonb) AS metadata_json
        FROM signal_time_series
        WHERE entity_kind = :entity_kind
          AND entity_id = ANY(:entity_ids)
          AND (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text))
        ORDER BY entity_id ASC, window_start ASC
        """,
        {"workspace_id": workspace_id, "entity_kind": entity_kind, "entity_ids": entity_ids},
    )
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[str(row["entity_id"])].append(row)
    return grouped


def _detect_change_points(
    series: list[dict[str, Any]], cluster_cfg: dict[str, Any]
) -> dict[str, Any]:
    """Точки разладки по разностям соседних корзин.

    Корзина — точка разладки, если |Δdoc_count| >= max(1.5 * mean|Δ|, 1).

    До 16.08.2026 первой здесь стояла ветка на ruptures (Pelt/Window) с настройками
    CHANGE_POINT_METHOD / _PENALTY / _JUMP, а этот путь числился запасным. Ветка не
    исполнилась ни разу — отказов было два, и каждого хватало по отдельности:
    ruptures ставился только в worker-образ, а обе кластерные задачи идут субпроцессом
    контейнера admin (scheduler._run_job_subprocess -> admin.backend.manual_jobs), где
    пакета нет; и даже там, где он есть, rpt.*.fit() получал python-список вместо
    ndarray и падал с AttributeError — на 282 реальных сериях из 282. Оба отказа молча
    глотал `except Exception: breakpoints = []`, а _thresholds_from_cfg три месяца писал
    в cluster_runs.thresholds «window/auto» как параметры прогона.

    Замер перед удалением (16.08.2026): даже если починить и тип, и образ, настроенный
    метод window нашёл бы точки в 5 сериях из 282 и в 0 из 199 у disruption — состав
    трендов не изменился бы. Цена была бы +119 МБ (scipy) в admin-образе.

    Порог в один документ не выбирали, он унаследован: на целых doc_count он значит
    «любое движение на единицу между корзинами — разладка» и срабатывает на 231 серии
    из 282. Это отдельная развилка (has_recent_change_point гейтит стадию stable и
    отбор срочных телеграм-алертов), а не то, что чинится сменой библиотеки.
    """
    if len(series) < max(int(cluster_cfg["change_point_min_size"]) * 2, 4):
        return {
            "breakpoints": [],
            "last_breakpoint_at": None,
            "change_point_strength": 0.0,
            "has_recent_change_point": False,
        }
    signal = [float(item["doc_count"]) for item in series]
    breakpoints: list[int] = []
    diffs = [signal[idx] - signal[idx - 1] for idx in range(1, len(signal))]
    if diffs:
        avg = sum(abs(diff) for diff in diffs) / len(diffs)
        threshold = max(avg * 1.5, 1.0)
        breakpoints = [idx for idx, diff in enumerate(diffs, start=1) if abs(diff) >= threshold]
    last_breakpoint_at = series[breakpoints[-1]]["window_end"] if breakpoints else None
    prev = signal[breakpoints[-1] - 1] if breakpoints and breakpoints[-1] - 1 >= 0 else signal[0]
    current = signal[breakpoints[-1]] if breakpoints else signal[-1]
    strength = round(abs(current - prev) / max(max(signal), 1.0), 4)
    recent_cutoff = datetime.now(UTC) - timedelta(
        hours=int(cluster_cfg["change_point_recent_hours"])
    )
    return {
        "breakpoints": breakpoints,
        "last_breakpoint_at": last_breakpoint_at.isoformat() if last_breakpoint_at else None,
        "change_point_strength": strength,
        "has_recent_change_point": bool(last_breakpoint_at and last_breakpoint_at >= recent_cutoff),
    }


def _temporal_metrics(series: list[dict[str, Any]], cluster_cfg: dict[str, Any]) -> dict[str, Any]:
    if not series:
        return {
            "current_rate": 0.0,
            "baseline_rate": 0.0,
            "velocity_score": 0.0,
            "acceleration_score": 0.0,
            "change_point_count": 0,
            "change_point_strength": 0.0,
            "has_recent_change_point": False,
            "breakpoints": [],
            "last_breakpoint_at": None,
        }
    short_hours = max(int(cluster_cfg["signal_short_window_hours"]), 1)
    now = datetime.now(UTC)
    short_cutoff = now - timedelta(hours=short_hours)
    baseline_cutoff = now - timedelta(days=int(cluster_cfg["signal_baseline_window_days"]))
    current_docs = sum(
        int(item["doc_count"]) for item in series if item["window_end"] >= short_cutoff
    )
    current_rate = round(current_docs / short_hours, 6)
    baseline_rows = [
        item for item in series if baseline_cutoff <= item["window_end"] < short_cutoff
    ]
    baseline_docs = sum(int(item["doc_count"]) for item in baseline_rows)
    baseline_hours = max(len(baseline_rows) * short_hours, short_hours)
    baseline_rate = round(baseline_docs / baseline_hours, 6)
    prev_cutoff = short_cutoff - timedelta(hours=short_hours)
    prev_docs = sum(
        int(item["doc_count"])
        for item in series
        if prev_cutoff <= item["window_end"] < short_cutoff
    )
    prev_rate = round(prev_docs / short_hours, 6)
    change_points = _detect_change_points(series, cluster_cfg)
    return {
        "current_rate": current_rate,
        "baseline_rate": baseline_rate,
        "velocity_score": round(current_rate - baseline_rate, 6),
        "acceleration_score": round(current_rate - prev_rate, 6),
        "change_point_count": len(change_points["breakpoints"]),
        "change_point_strength": change_points["change_point_strength"],
        "has_recent_change_point": change_points["has_recent_change_point"],
        "breakpoints": change_points["breakpoints"],
        "last_breakpoint_at": change_points["last_breakpoint_at"],
    }


async def _load_semantic_state(
    session: AsyncSession,
    workspace_id: str | None,
    cluster_cfg: dict[str, Any],
    qdrant: QdrantFrontierClient,
) -> list[dict[str, Any]]:
    rows = await _existing(
        session,
        "semantic_clusters",
        workspace_id,
        int(cluster_cfg["semantic_cluster_archive_hours"]),
    )
    doc_ids = sorted({doc_id for row in rows for doc_id in (row.get("doc_ids") or [])})
    if not doc_ids:
        return []
    post_rows = await _rows(
        session,
        """
        SELECT p.id, p.workspace_id, p.source_id, p.content, p.published_at,
               COALESCE(p.relevance_score, 0) AS relevance_score,
               COALESCE(s.source_score, s.source_authority, 0) AS source_score,
               COALESCE(p.tags, '[]'::jsonb) AS tags,
               COALESCE(p.extra, '{}'::jsonb) AS extra
        FROM posts p
        JOIN sources s ON s.id = p.source_id
        WHERE p.id = ANY(:doc_ids)
        """,
        {"doc_ids": doc_ids},
    )
    posts = _posts_from_docs(post_rows, await qdrant.fetch_documents(doc_ids))
    posts_by_id = {post.post_id: post for post in posts}
    post_workspaces = {post["id"]: post["workspace_id"] for post in post_rows}
    loaded: list[dict[str, Any]] = []
    for row in rows:
        if any(post_workspaces.get(doc_id) != row["workspace_id"] for doc_id in row.get("doc_ids") or []):
            logger.warning("Skipping mixed or orphaned semantic cluster %s", row["id"] )
            continue
        group_posts = [
            posts_by_id[doc_id] for doc_id in row.get("doc_ids") or []
            if doc_id in posts_by_id and posts_by_id[doc_id].workspace_id == row["workspace_id"]
        ]
        if not group_posts:
            continue
        row["posts"] = group_posts
        row["cluster_id"] = row["id"]
        row["centroid"] = _centroid([post.vector for post in group_posts])
        row["avg_relevance"] = float(row.get("avg_relevance") or 0.0)
        row["avg_source_score"] = float(row.get("avg_source_score") or 0.0)
        loaded.append(row)
    return loaded


def _semantic_results(
    posts: list[ClusterPost],
    groups: list[list[ClusterPost]],
    existing_clusters: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for group in groups:
        centroid = _centroid([post.vector for post in group])
        representative = _representative(group, centroid)
        concepts = [
            name
            for name, _ in Counter(tag for post in group for tag in post.tags if tag).most_common(8)
        ]
        top_terms = _top_terms(group)
        cluster_key, existing_id, related = _semantic_identity(
            group, representative, concepts, existing_clusters
        )
        evidence = [
            {
                "post_id": p.post_id,
                "source_id": p.source_id,
                "published_at": p.published_at.isoformat(),
                "title": p.title,
                "url": p.url,
            }
            for p in sorted(group, key=lambda x: x.published_at, reverse=True)[:5]
        ]
        source_dist = Counter(post.source_id for post in group)
        prov = _provenance(group)
        prov_echoes = _echoes_from(prov, group, representative.workspace_id)
        results.append(
            {
                "cluster_key": cluster_key,
                "existing_id": existing_id,
                "workspace_id": representative.workspace_id,
                "title": representative.title,
                "representative_post_id": representative.post_id,
                "post_count": len(group),
                "source_count": len(source_dist),
                **_provenance_fields(prov, raw_source_count=len(source_dist)),
                "_echo_edges": prov_echoes,
                "doc_ids": [p.post_id for p in group],
                "source_ids": sorted(source_dist),
                "top_concepts": concepts,
                "evidence": evidence,
                "representative_evidence": next(
                    (item for item in evidence if item["post_id"] == representative.post_id),
                    evidence[0],
                ),
                "related_cluster_ids": related,
                "lifecycle_state": "active" if existing_id else "new",
                "avg_relevance": round(sum(p.relevance_score for p in group) / len(group), 4),
                "avg_source_score": round(sum(p.source_score for p in group) / len(group), 4),
                "freshness_score": round(max(_freshness(p.published_at) for p in group), 4),
                "coherence_score": round(_coherence(group, centroid), 4),
                "first_seen_at": min(p.published_at for p in group),
                "last_seen_at": max(p.published_at for p in group),
                "centroid": centroid,
                "posts": group,
                "explainability": {
                    "why_clustered": "Embedding similarity within time window.",
                    "top_terms": top_terms,
                    "top_concepts": concepts,
                    "source_distribution": dict(source_dist),
                    "time_span": {
                        "first_seen_at": min(p.published_at for p in group).isoformat(),
                        "last_seen_at": max(p.published_at for p in group).isoformat(),
                    },
                },
            }
        )
    return results


def _merge_semantic_candidates(
    items: list[dict[str, Any]], cluster_cfg: dict[str, Any]
) -> tuple[list[dict[str, Any]], int]:
    if not bool(cluster_cfg.get("semantic_merge_enabled", True)):
        return items, 0
    threshold = float(cluster_cfg.get("semantic_merge_similarity_threshold", 0.78))
    title_threshold = float(cluster_cfg.get("semantic_merge_title_overlap_threshold", 0.4))
    concept_threshold = float(cluster_cfg.get("semantic_merge_concept_overlap_threshold", 0.5))
    max_gap_hours = int(cluster_cfg.get("semantic_merge_max_gap_hours", 168))
    merged_count = 0
    kept: list[dict[str, Any]] = []
    absorbed_ids: set[str] = set()
    items = sorted(
        items, key=lambda item: (item["last_seen_at"], item["coherence_score"]), reverse=True
    )

    for idx, current in enumerate(items):
        current_id = (
            current.get("existing_id") or current.get("cluster_id") or current.get("cluster_key")
        )
        if current_id in absorbed_ids:
            continue
        current_terms = set(
            current.get("explainability", {}).get("top_terms") or _terms(current.get("title") or "")
        )
        current_concepts = set(current.get("top_concepts") or [])
        current_doc_ids = set(current.get("doc_ids") or [])
        merged_ids: list[str] = []

        for other in items[idx + 1 :]:
            other_id = (
                other.get("existing_id") or other.get("cluster_id") or other.get("cluster_key")
            )
            if other_id in absorbed_ids or other.get("workspace_id") != current.get("workspace_id"):
                continue
            gap_hours = (
                abs((current["last_seen_at"] - other["last_seen_at"]).total_seconds()) / 3600.0
            )
            if gap_hours > max_gap_hours:
                continue
            centroid_similarity = _cos(current.get("centroid") or [], other.get("centroid") or [])
            title_overlap = _jaccard(
                current_terms,
                set(
                    other.get("explainability", {}).get("top_terms")
                    or _terms(other.get("title") or "")
                ),
            )
            concept_overlap = _jaccard(current_concepts, set(other.get("top_concepts") or []))
            doc_overlap = len(current_doc_ids & set(other.get("doc_ids") or [])) / max(
                len(current_doc_ids | set(other.get("doc_ids") or [])), 1
            )
            temporal_proximity = max(0.0, 1.0 - (gap_hours / max(max_gap_hours, 1)))
            similarity = (
                centroid_similarity * 0.45
                + concept_overlap * 0.25
                + title_overlap * 0.15
                + temporal_proximity * 0.10
                + doc_overlap * 0.05
            )
            if similarity < threshold and not (
                title_overlap >= title_threshold and concept_overlap >= concept_threshold
            ):
                continue

            absorbed_ids.add(other_id)
            merged_ids.append(other_id)
            current["doc_ids"] = sorted(
                set(current.get("doc_ids") or []) | set(other.get("doc_ids") or [])
            )
            current["source_ids"] = sorted(
                set(current.get("source_ids") or []) | set(other.get("source_ids") or [])
            )
            current["source_count"] = len(current["source_ids"])
            current["post_count"] = len(current["doc_ids"])
            current["posts"] = sorted(
                (current.get("posts") or []) + (other.get("posts") or []),
                key=lambda post: post.published_at,
                reverse=True,
            )
            current["top_concepts"] = [
                name
                for name, _ in Counter(
                    (current.get("top_concepts") or []) + (other.get("top_concepts") or [])
                ).most_common(8)
            ]
            current["evidence"] = (current.get("evidence") or []) + [
                item
                for item in (other.get("evidence") or [])
                if item not in (current.get("evidence") or [])
            ]
            current["related_cluster_ids"] = sorted(
                set(current.get("related_cluster_ids") or [])
                | set(other.get("related_cluster_ids") or [])
            )
            current["first_seen_at"] = min(current["first_seen_at"], other["first_seen_at"])
            current["last_seen_at"] = max(current["last_seen_at"], other["last_seen_at"])
            current["avg_relevance"] = round(
                sum(post.relevance_score for post in current["posts"])
                / max(len(current["posts"]), 1),
                4,
            )
            current["avg_source_score"] = round(
                sum(post.source_score for post in current["posts"]) / max(len(current["posts"]), 1),
                4,
            )
            current["freshness_score"] = round(
                max(_freshness(post.published_at) for post in current["posts"]), 4
            )
            current["centroid"] = _centroid([post.vector for post in current["posts"]])
            current["coherence_score"] = round(_coherence(current["posts"], current["centroid"]), 4)
            current["representative_post_id"] = _representative(
                current["posts"], current["centroid"]
            ).post_id
            current["representative_evidence"] = next(
                (
                    item
                    for item in current["evidence"]
                    if item["post_id"] == current["representative_post_id"]
                ),
                current["evidence"][0],
            )
            current["title"] = next(
                (
                    post.title
                    for post in current["posts"]
                    if post.post_id == current["representative_post_id"]
                ),
                current["title"],
            )
            merged_count += 1
            current_terms = set(_top_terms(current["posts"]))
            current_concepts = set(current["top_concepts"])
            current_doc_ids = set(current["doc_ids"])

        if merged_ids:
            explainability = dict(current.get("explainability") or {})
            explainability["merged_semantic_ids"] = merged_ids
            _merged_prov = _provenance(current["posts"])
            current.update(
                _provenance_fields(_merged_prov, raw_source_count=current["source_count"])
            )
            current["_echo_edges"] = _echoes_from(
                _merged_prov, current["posts"], current["workspace_id"]
            )
            explainability["top_terms"] = _top_terms(current["posts"])
            explainability["top_concepts"] = current["top_concepts"]
            explainability["source_distribution"] = dict(
                Counter(post.source_id for post in current["posts"])
            )
            explainability["time_span"] = {
                "first_seen_at": current["first_seen_at"].isoformat(),
                "last_seen_at": current["last_seen_at"].isoformat(),
            }
            current["explainability"] = explainability
        kept.append(current)
    return kept, merged_count


def _existing_signal_lookup(
    existing_trends: list[dict[str, Any]],
    existing_emerging: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[tuple[Any, Any], int]]:
    """Index prior signals by (workspace_id, doc_id) -> position in scan order.

    Replaces a `next(row for row in [*existing_trends, *existing_emerging] ...)` that
    sat *inside* the per-group loop: every group rebuilt the concatenated list and a
    fresh `set()` of each row's doc_ids, i.e. O(groups x rows) with ~30k rows in the
    30-day window.

    Keeping the FIRST position per key reproduces `next()` exactly — among the rows
    sharing a doc_id with a group, the earliest in the same scan order wins, trends
    before emerging signals and newer before older within each.
    """
    rows = [*existing_trends, *existing_emerging]
    first_owner: dict[tuple[Any, Any], int] = {}
    for position, row in enumerate(rows):
        workspace_id = row.get("workspace_id")
        for doc_id in row.get("doc_ids") or []:
            first_owner.setdefault((workspace_id, doc_id), position)
    return rows, first_owner


def _existing_signal_for(
    rows: list[dict[str, Any]],
    first_owner: dict[tuple[Any, Any], int],
    workspace_id: str,
    doc_ids: list[str],
) -> dict[str, Any] | None:
    """The row the replaced `next()` would have returned, or None.

    `min` — not the first hit while walking doc_ids: the winner is the earliest row in
    scan order, which need not own the lowest-sorted doc_id.
    """
    owners = [
        position
        for doc_id in doc_ids
        if (position := first_owner.get((workspace_id, doc_id))) is not None
    ]
    return rows[min(owners)] if owners else None


def _pairwise_cohesion(
    group: list[ClusterPost], similarity_threshold: float, max_gap_hours: int
) -> dict[str, Any]:
    """Проверка promotion, без изменения состава connected component.

    Все пары должны проходить исходные cosine/time gates. Возвращаем первый
    контрпример, а не выдаём его cosine за минимум всей группы.
    Большие положительные группы проверяются блоками NumPy, без N×N матрицы.
    """
    result: dict[str, Any] = {
        "enabled": True, "passed": True, "similarity_threshold": similarity_threshold,
        "max_gap_hours": max_gap_hours,
    }
    ordered = sorted(group, key=lambda post: post.post_id)
    if len(ordered) < 2:
        return result
    first = min(ordered, key=lambda post: post.published_at)
    last = max(ordered, key=lambda post: post.published_at)
    span_hours = (last.published_at - first.published_at).total_seconds() / 3600
    result["group_span_hours"] = round(span_hours, 6)
    if span_hours > max_gap_hours:
        return {**result, "passed": False, "failure_reason": "time_span",
                "witness_ids": [first.post_id, last.post_id]}

    def failure(left: ClusterPost, right: ClusterPost, similarity: float) -> dict[str, Any]:
        return {**result, "passed": False, "failure_reason": "pair_similarity",
                "witness_ids": [left.post_id, right.post_id],
                "witness_similarity": round(similarity, 6) if math.isfinite(similarity) else None}

    if np is not None and len(ordered) >= 64:
        vectors = np.asarray([post.vector for post in ordered], dtype=np.float64)
        norms = np.linalg.norm(vectors, axis=1)
        vectors = vectors / np.where(norms > 0, norms, 1.0)[:, None]
        # Максимум около 8 MiB промежуточных cosine, даже для большой группы.
        block_size = max(1, min(len(ordered), (8 * 1024 * 1024) // (8 * len(ordered))))
        for start in range(0, len(ordered), block_size):
            dots = vectors[start:start + block_size] @ vectors.T
            for offset, values in enumerate(dots):
                index = start + offset
                tail = values[index + 1:]
                candidates = np.flatnonzero(
                    ~np.isfinite(tail) | (tail <= similarity_threshold + _COMPONENT_COSINE_EPS)
                )
                for candidate in candidates:
                    other = index + 1 + int(candidate)
                    # Тот же scalar oracle, что у _components на границе порога.
                    similarity = _cos(ordered[index].vector, ordered[other].vector)
                    if not math.isfinite(similarity) or similarity < similarity_threshold:
                        return failure(ordered[index], ordered[other], similarity)
        return result
    for index, left in enumerate(ordered):
        for right in ordered[index + 1:]:
            similarity = _cos(left.vector, right.vector)
            if not math.isfinite(similarity) or similarity < similarity_threshold:
                return failure(left, right, similarity)
    return result


def _signal_results(
    semantic: list[dict[str, Any]],
    existing_trends: list[dict[str, Any]],
    existing_emerging: list[dict[str, Any]],
    cluster_cfg: dict[str, Any],
    *,
    signal_series_by_id: dict[str, list[dict[str, Any]]] | None = None,
    weak_snapshots_out: list[dict[str, Any]] | None = None,
    rejected_trends_out: list[dict[str, Any]] | None = None,
    subgroup_diagnostics_out: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    subgroup_mode = cluster_cfg.get("trend_cluster_subgroup_mode", "legacy")
    if subgroup_mode not in {"legacy", "artifact_complete_link_v1"}:
        raise ValueError(f"Unknown trend subgroup mode: {subgroup_mode}")
    diversity_mode = cluster_cfg.get("trend_cluster_source_diversity_mode", "legacy")
    if diversity_mode not in {"legacy", "artifact_simpson_v1"}:
        raise ValueError(f"Unknown source diversity mode: {diversity_mode}")
    unit_raw_posts: dict[str, list[ClusterPost]] = {}
    unit_parent_ids: dict[str, set[str]] = {}
    unit_embedding_post_ids: dict[str, str] = {}
    if subgroup_mode == "artifact_complete_link_v1":
        raw_posts = [post for item in semantic for post in item["posts"]]
        artifacts = independent_artifact_groups(raw_posts)
        parent_ids_by_doc: dict[str, set[str]] = defaultdict(set)
        for item in semantic:
            real_id = item.get("cluster_id") or _digest(item["cluster_key"], "semantic")
            for post in item["posts"]:
                parent_ids_by_doc[post.post_id].add(real_id)
        embedding_posts = [
            min(
                group,
                key=lambda post: (
                    -min(len(post.content or ""), 2000),
                    post.published_at,
                    post.post_id,
                ),
            )
            for group in artifacts
        ]
        representatives = [
            replace(
                group[0],
                content=embedding.content,
                vector=embedding.vector,
                title=embedding.title,
                tags=embedding.tags,
            )
            for group, embedding in zip(artifacts, embedding_posts)
        ]
        signal_semantic = _semantic_results(
            representatives, [[post] for post in representatives], []
        )
        for item, artifact, embedding in zip(signal_semantic, artifacts, embedding_posts):
            unit_id = _digest(f"{artifact[0].workspace_id}|{artifact[0].post_id}", "artifact")
            item["cluster_id"] = unit_id
            unit_raw_posts[unit_id] = artifact
            unit_embedding_post_ids[unit_id] = embedding.post_id
            unit_parent_ids[unit_id] = {
                real_id for post in artifact for real_id in parent_ids_by_doc[post.post_id]
            }
    else:
        signal_semantic = semantic
    trend_posts: list[ClusterPost] = []
    semantic_by_id: dict[str, dict[str, Any]] = {}
    for item in signal_semantic:
        semantic_id = item.get("cluster_id") or _digest(item["cluster_key"], "semantic")
        item["cluster_id"] = semantic_id
        semantic_by_id[semantic_id] = item
        rep_post = next(
            (post for post in item["posts"] if post.post_id == item["representative_post_id"]),
            item["posts"][0],
        )
        trend_posts.append(
            ClusterPost(
                semantic_id,
                rep_post.workspace_id,
                rep_post.source_id,
                rep_post.content,
                item["last_seen_at"],
                item["avg_relevance"],
                item["avg_source_score"],
                item["top_concepts"],
                item["title"],
                rep_post.url,
                item["centroid"],
            )
        )
    component_groups = _components(
        trend_posts,
        float(cluster_cfg["trend_cluster_similarity_threshold"]),
        int(cluster_cfg["trend_cluster_max_gap_hours"]),
    )
    group_diagnostics: list[dict[str, Any] | None] = []
    if subgroup_mode == "artifact_complete_link_v1":
        groups = []
        for parent_group in component_groups:
            subgroups, diagnostic = coherent_candidates(
                parent_group,
                float(cluster_cfg["trend_cluster_similarity_threshold"]),
                int(cluster_cfg["trend_cluster_max_gap_hours"]),
            )
            groups.extend(subgroups)
            group_diagnostics.extend([diagnostic] * len(subgroups))
            if subgroup_diagnostics_out is not None:
                subgroup_diagnostics_out.append(diagnostic)
    else:
        groups = component_groups
        group_diagnostics = [None] * len(groups)
    subgroup_existing = []
    if subgroup_mode == "artifact_complete_link_v1":
        raw_to_unit = {
            post.post_id: unit_id
            for unit_id, artifact in unit_raw_posts.items()
            for post in artifact
        }

        def identity_docs(doc_ids: list[str]) -> list[str]:
            # New copies of one known artifact are one matching vote. Documents
            # outside this run retain a separate raw namespace.
            return sorted({
                f"artifact:{raw_to_unit[doc_id]}" if doc_id in raw_to_unit
                else f"raw:{doc_id}"
                for doc_id in doc_ids
            })

        def identity_prior_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            """Add verified full-membership aliases only to identity matching."""
            projected = []
            for row in rows:
                projected.append({**row, "doc_ids": identity_docs(row.get("doc_ids") or [])})
                if row.get("workspace_id") != "design":
                    continue
                explainability = row.get("explainability") or {}
                if isinstance(explainability, str):
                    try:
                        explainability = json.loads(explainability)
                    except ValueError:
                        continue
                if not isinstance(explainability, dict):
                    continue
                practice = explainability.get("practice_change")
                if not isinstance(practice, dict) or (
                    practice.get("status") != "verified"
                    or practice.get("version") != PRACTICE_VERSION
                    or practice.get("workspace_id") != "design"
                ):
                    continue
                alias = practice.get("candidate_doc_ids")
                actual = row.get("doc_ids") or []
                if (not isinstance(alias, list) or not alias
                    or any(not isinstance(doc_id, str) or not doc_id for doc_id in alias)
                    or len(set(alias)) != len(alias)
                    or not set(actual) <= set(alias)):
                    continue
                projected.append({**row, "doc_ids": identity_docs(alias)})
            return projected

        subgroup_existing = assign_subgroup_identities(
            [{"workspace_id": group[0].workspace_id,
              "doc_ids": identity_docs([
                  post.post_id for unit in group
                  for post in unit_raw_posts[unit.post_id]
              ])}
             for group in groups],
            identity_prior_rows(existing_trends),
            identity_prior_rows(existing_emerging),
        )
    existing_rows, existing_owner = _existing_signal_lookup(existing_trends, existing_emerging)
    prior_trends_by_doc: dict[tuple[str, str], set[str]] = defaultdict(set)
    if rejected_trends_out is not None and (
        subgroup_mode == "artifact_complete_link_v1"
        or
        diversity_mode == "artifact_simpson_v1"
        or cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False)
    ):
        for row in existing_trends:
            for doc_id in row.get("doc_ids") or []:
                prior_trends_by_doc[(row["workspace_id"], doc_id)].add(row["id"])
    if rejected_trends_out is not None and subgroup_mode == "artifact_complete_link_v1":
        processed_ids = {post.post_id for artifact in unit_raw_posts.values() for post in artifact}
        processed_workspaces = {post.workspace_id for artifact in unit_raw_posts.values()
                                for post in artifact}
        for row in existing_trends:
            if row.get("workspace_id") in processed_workspaces and (
                processed_ids.intersection(row.get("doc_ids") or [])
                or row.get("_subgroup_alias_overlap")
            ):
                rejected_trends_out.append({
                    "id": row["id"],
                    "signal_key": row.get("cluster_key"),
                    "reason": "subgroup_revalidation",
                })
    stable, emerging = [], []
    signal_series_by_id = signal_series_by_id or {}
    for group_index, group in enumerate(groups):
        semantic_group = [semantic_by_id[item.post_id] for item in group]
        representative_posts = [post for item in semantic_group for post in item["posts"]]
        if subgroup_mode == "artifact_complete_link_v1":
            representative_posts.sort(key=lambda post: (post.published_at, post.post_id))
        doc_ids = (
            sorted({post.post_id for unit in group for post in unit_raw_posts[unit.post_id]})
            if subgroup_mode == "artifact_complete_link_v1"
            else sorted({doc_id for item in semantic_group for doc_id in item["doc_ids"]})
        )
        source_ids = sorted(
            {source_id for item in semantic_group for source_id in item["source_ids"]}
        )
        evidence = [ev for item in semantic_group for ev in item["evidence"][:2]][:6]
        keywords = [
            name
            for name, _ in Counter(
                term for item in semantic_group for term in item["top_concepts"]
            ).most_common(8)
        ]
        vectors = [post.vector for item in semantic_group for post in item["posts"]]
        centroid = _centroid(vectors)
        coherence_score = round(sum(_cos(v, centroid) for v in vectors) / max(len(vectors), 1), 4)
        last_seen = max(item["last_seen_at"] for item in semantic_group)
        first_seen = min(item["first_seen_at"] for item in semantic_group)
        source_diversity = round(
            (
                0.0
                if len(source_ids) <= 1
                else min(1.0, len(source_ids) / max(len(semantic_group), 2))
            ),
            4,
        )
        diversity_details: dict[str, Any] = {"mode": "legacy"}
        if subgroup_mode == "artifact_complete_link_v1" and diversity_mode == "artifact_simpson_v1":
            # These representatives already correspond one-to-one with proven
            # artifact units. Re-running title/URL dedup on a composite (earliest
            # date + fullest title) can merge two distinct original artifacts.
            counts = Counter(post.source_id for post in representative_posts)
            total = sum(counts.values())
            source_diversity = round(
                1.0 - sum((count / total) ** 2 for count in counts.values()) if total else 0.0,
                4,
            )
            diversity_details = {
                "mode": "artifact_simpson_v1",
                "unit": "exact_artifact_earliest_observed_feed",
                "raw_post_count": len(doc_ids),
                "artifact_count": total,
                "artifact_source_distribution": dict(sorted(counts.items())),
            }
        elif diversity_mode == "artifact_simpson_v1":
            source_diversity, diversity_details = artifact_source_balance([
                ProvenancePost(post_id=post.post_id, source_id=post.source_id,
                               published_at=post.published_at, url=post.url, title=post.title)
                for item in semantic_group for post in item["posts"]
            ])
        pairwise_cohesion = (
            _pairwise_cohesion(
                group, float(cluster_cfg["trend_cluster_similarity_threshold"]),
                int(cluster_cfg["trend_cluster_max_gap_hours"]),
            )
            if (subgroup_mode == "artifact_complete_link_v1"
                or cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False))
            else {"enabled": False, "passed": True}
        )
        freshness_score = round(_freshness(last_seen), 4)
        evidence_strength = round(
            min(
                1.0,
                (len(evidence) / max(int(cluster_cfg["cluster_min_evidence_count"]), 1)) * 0.5
                + sum(item["avg_relevance"] for item in semantic_group)
                / max(len(semantic_group), 1)
                * 0.5,
            ),
            4,
        )
        recent_docs = sum(
            1
            for post in representative_posts
            if post.published_at >= datetime.now(UTC) - timedelta(days=7)
        )
        burst_score = round(
            min(1.0, recent_docs / max(len(representative_posts) if subgroup_mode == "artifact_complete_link_v1" else len(doc_ids), 1)
                + min(len(semantic_group), 4) * 0.08), 4
        )
        novelty_score = round(
            min(1.0, (len(set(keywords[:5])) / 5.0) * 0.5 + source_diversity * 0.5), 4
        )
        rep = max(
            group,
            key=lambda item: item.relevance_score
            + item.source_score
            + _freshness(item.published_at),
        )
        existing = (
            subgroup_existing[group_index]
            if subgroup_mode == "artifact_complete_link_v1"
            else _existing_signal_for(existing_rows, existing_owner, rep.workspace_id, doc_ids)
        )
        signal_key = (
            existing.get("cluster_key")
            if existing and existing.get("cluster_key")
            else (
                existing.get("signal_key")
                if existing
                else (
                    _digest("|".join([rep.workspace_id, subgroup_mode, *doc_ids]), "signal")
                    if subgroup_mode == "artifact_complete_link_v1"
                    else _digest(
                        "|".join([rep.workspace_id, " ".join(_terms(rep.title))[:120],
                                  ",".join(sorted(keywords[:5]))]), "signal",
                    )
                )
            )
        )
        combined_series: dict[datetime, dict[str, Any]] = {}
        if subgroup_mode == "artifact_complete_link_v1":
            series_input = _series_rows_for_posts(
                workspace_id=rep.workspace_id, entity_kind="subgroup",
                entity_id=signal_key, posts=representative_posts,
                bucket_hours=int(cluster_cfg["signal_short_window_hours"]),
            )
        else:
            series_input = [point for semantic_item in semantic_group
                            for point in signal_series_by_id.get(semantic_item["cluster_id"], [])]
        for point in series_input:
                bucket = combined_series.setdefault(
                    point["window_start"],
                    {
                        "window_start": point["window_start"],
                        "window_end": point["window_end"],
                        "doc_count": 0,
                        "source_ids": set(),
                        "avg_relevance_sum": 0.0,
                        "avg_source_score_sum": 0.0,
                        "rows": 0,
                        "freshness_score": 0.0,
                    },
                )
                bucket["doc_count"] += int(point["doc_count"])
                bucket["source_ids"].update(point.get("metadata_json", {}).get("source_ids", []))
                bucket["avg_relevance_sum"] += float(point["avg_relevance"])
                bucket["avg_source_score_sum"] += float(point["avg_source_score"])
                bucket["rows"] += 1
                bucket["freshness_score"] = max(
                    bucket["freshness_score"], float(point["freshness_score"])
                )
        signal_series = []
        for bucket in sorted(combined_series.values(), key=lambda item: item["window_start"]):
            signal_series.append(
                {
                    "window_start": bucket["window_start"],
                    "window_end": bucket["window_end"],
                    "doc_count": bucket["doc_count"],
                    "source_count": len(bucket["source_ids"]),
                    "avg_relevance": round(bucket["avg_relevance_sum"] / max(bucket["rows"], 1), 4),
                    "avg_source_score": round(
                        bucket["avg_source_score_sum"] / max(bucket["rows"], 1), 4
                    ),
                    "freshness_score": bucket["freshness_score"],
                    "window_rate": round(
                        bucket["doc_count"] / max(int(cluster_cfg["signal_short_window_hours"]), 1),
                        6,
                    ),
                }
            )
        temporal = _temporal_metrics(signal_series, cluster_cfg)
        raw_signal_score = round(
            max(
                0.0,
                min(
                    1.0,
                    burst_score * 0.18
                    + temporal["velocity_score"] * float(cluster_cfg["signal_velocity_weight"])
                    + temporal["acceleration_score"]
                    * float(cluster_cfg["signal_acceleration_weight"])
                    + coherence_score * 0.2
                    + novelty_score * 0.12
                    + source_diversity * 0.12
                    + freshness_score * 0.08
                    + evidence_strength * 0.06
                    + temporal["change_point_strength"] * 0.14,
                ),
            ),
            4,
        )
        april_fools = _april_fools_penalty(
            [post for item in semantic_group for post in item["posts"]],
            cluster_cfg,
        )
        signal_score = round(raw_signal_score * float(april_fools["score_multiplier"]), 4)
        stage = "weak"
        if (
            pairwise_cohesion["passed"]
            and len(semantic_group) >= int(cluster_cfg["trend_cluster_min_semantic_clusters"])
            and (len(representative_posts) if subgroup_mode == "artifact_complete_link_v1" else len(doc_ids))
            >= int(cluster_cfg["trend_cluster_min_docs"])
            and len(source_ids) >= int(cluster_cfg["signal_min_source_count"])
            and signal_score >= float(cluster_cfg["trend_cluster_stable_threshold"])
            and source_diversity >= float(cluster_cfg["trend_cluster_min_source_diversity"])
            and (temporal["has_recent_change_point"] or temporal["velocity_score"] > 0)
        ):
            stage = "stable"
        elif (
            pairwise_cohesion["passed"]
            and signal_score >= float(cluster_cfg["trend_cluster_emerging_threshold"])
            and len(evidence) >= int(cluster_cfg["cluster_min_evidence_count"])
            and len(source_ids) >= int(cluster_cfg["signal_min_source_count"])
            and source_diversity >= float(cluster_cfg["trend_cluster_min_source_diversity"])
            and (
                temporal["has_recent_change_point"]
                or temporal["velocity_score"] > 0
                or temporal["acceleration_score"] > 0
            )
        ):
            stage = "emerging"
        elif last_seen < datetime.now(UTC) - timedelta(days=10) or (
            temporal["velocity_score"] <= 0 and not temporal["has_recent_change_point"]
        ):
            stage = "fading"
        if stage in {"stable", "emerging"} and bool(april_fools["stage_blocked"]):
            stage = "weak"
        proposed_stage = stage
        promotion_held = (
            subgroup_mode == "artifact_complete_link_v1"
            and stage in {"stable", "emerging"}
        )
        if promotion_held:
            stage = "weak"
        confidence = round(
            min(1.0, coherence_score * 0.45 + evidence_strength * 0.30 + source_diversity * 0.25), 4
        )
        below_weak_gate = (
            signal_score < float(cluster_cfg.get("weak_signal_min_score", 0.42))
            or confidence < float(cluster_cfg.get("weak_signal_min_confidence", 0.52))
            or source_diversity < float(cluster_cfg.get("weak_signal_min_source_diversity", 0.2))
            or len(source_ids) < int(cluster_cfg.get("weak_signal_min_source_count", 1))
        )
        suppressed = (
            stage == "weak"
            and not bool(cluster_cfg.get("persist_weak_signals", True))
            and below_weak_gate
        )
        promotion_block_reasons = []
        if promotion_held:
            promotion_block_reasons.append("subgroup_trend_evidence_unverified")
        if not pairwise_cohesion["passed"]:
            promotion_block_reasons.append("pairwise_cohesion")
        if (
            diversity_mode == "artifact_simpson_v1"
            and source_diversity < float(cluster_cfg["trend_cluster_min_source_diversity"])
        ):
            promotion_block_reasons.append("source_diversity")
        # Проверяем и подавленные weak-кандидаты: прежний stable не должен
        # переживать отзыв только потому, что новый результат не сохраняется.
        if (
            rejected_trends_out is not None
            and subgroup_mode == "legacy"
            and stage != "stable"
            and promotion_block_reasons
        ):
            # После слияния группа может наследовать несколько прежних stable.
            # Отзываем все пересечения; retained_ids позднее защищает ID,
            # который другая прошедшая проверку группа действительно обновила.
            overlapping_ids: set[str] = set()
            for doc_id in doc_ids:
                overlapping_ids.update(prior_trends_by_doc.get((rep.workspace_id, doc_id), ()))
            for trend_id in sorted(overlapping_ids):
                rejected_trends_out.append({
                    "id": trend_id,
                    "signal_key": signal_key,
                    "reason": ";".join(promotion_block_reasons),
                    "source_diversity_score": source_diversity,
                    "source_diversity_mode": diversity_mode,
                    "pairwise_cohesion": pairwise_cohesion,
                })
        if stage == "weak" and weak_snapshots_out is not None:
            # RSI Фаза 0: снимок weak-кандидата (в т.ч. подавленного) для ретро-петли.
            weak_snapshots_out.append(
                {
                    "signal_key": signal_key,
                    "workspace_id": rep.workspace_id,
                    "title": rep.title,
                    "stage": stage,
                    "suppressed": suppressed,
                    "suppression_reason": (
                        _weak_gate_reason(
                            signal_score, confidence, source_diversity, len(source_ids), cluster_cfg
                        )
                        if below_weak_gate
                        else None
                    ),
                    "signal_score": signal_score,
                    "confidence": confidence,
                    "burst_score": burst_score,
                    "source_diversity": source_diversity,
                    "source_count": len(source_ids),
                    "doc_count": (len(representative_posts)
                                  if subgroup_mode == "artifact_complete_link_v1" else len(doc_ids)),
                    "velocity_score": temporal["velocity_score"],
                    "acceleration_score": temporal["acceleration_score"],
                    "keywords": keywords[:12],
                }
            )
        if suppressed:
            continue
        merged_top_terms = [
            name
            for name, _ in Counter(
                term
                for item in semantic_group
                for term in (item.get("explainability", {}) or {}).get("top_terms", [])
            ).most_common(8)
        ]
        prov_trend = _provenance([post for item in semantic_group for post in item["posts"]])
        payload = {
            "existing_id": existing.get("id") if existing else None,
            "signal_key": signal_key,
            "workspace_id": rep.workspace_id,
            "title": rep.title,
            "signal_stage": stage,
            "signal_score": signal_score,
            "confidence": confidence,
            "semantic_cluster_ids": (
                sorted({real_id for unit in group for real_id in unit_parent_ids[unit.post_id]})
                if subgroup_mode == "artifact_complete_link_v1"
                else sorted(item["cluster_id"] for item in semantic_group)
            ),
            "doc_ids": doc_ids,
            **({"independent_artifact_count": len(representative_posts)}
               if subgroup_mode == "artifact_complete_link_v1" else {}),
            "source_ids": source_ids,
            "source_count": len(source_ids),
            **_provenance_fields(prov_trend, raw_source_count=len(source_ids)),
            "keywords": keywords,
            "evidence": evidence,
            "recommended_watch_action": (
                "Track for 48h and compare source diversity before promoting to stable trend."
                if stage in {"weak", "emerging"}
                else "Promote to trend evidence and watch for fading."
            ),
            "burst_score": burst_score,
            "coherence_score": coherence_score,
            "novelty_score": novelty_score,
            "source_diversity_score": source_diversity,
            "freshness_score": freshness_score,
            "evidence_strength_score": evidence_strength,
            "velocity_score": temporal["velocity_score"],
            "acceleration_score": temporal["acceleration_score"],
            "baseline_rate": temporal["baseline_rate"],
            "current_rate": temporal["current_rate"],
            "change_point_count": temporal["change_point_count"],
            "change_point_strength": temporal["change_point_strength"],
            "has_recent_change_point": temporal["has_recent_change_point"],
            "first_seen_at": first_seen,
            "last_seen_at": last_seen,
            "centroid": centroid,
            "series_posts": representative_posts,
            "explainability": {
                **({"subgroup": {
                    "mode": subgroup_mode,
                    "proposed_stage": proposed_stage,
                    "algorithm": group_diagnostics[group_index]["algorithm"],
                    "parent_size": group_diagnostics[group_index]["parent_size"],
                    "group_size": len(group),
                    "independent_artifact_count": len(representative_posts),
                    "raw_doc_count": len(doc_ids),
                    "parent_semantic_ids": sorted({
                        real_id for unit in group for real_id in unit_parent_ids[unit.post_id]
                    }),
                    "artifact_embedding_post_ids": dict(sorted(
                        (unit_raw_posts[unit.post_id][0].post_id,
                         unit_embedding_post_ids[unit.post_id])
                        for unit in group
                    )),
                    "limit_exceeded": group_diagnostics[group_index]["limit_exceeded"],
                    "truncated": group_diagnostics[group_index]["truncated"],
                    "visited_states": group_diagnostics[group_index]["visited_states"],
                    "enumerated_cliques": group_diagnostics[group_index]["enumerated_cliques"],
                    "fallback_groups": group_diagnostics[group_index]["fallback_groups"],
                    "max_states": group_diagnostics[group_index]["max_states"],
                    "max_cliques": group_diagnostics[group_index]["max_cliques"],
                    "max_component_size": group_diagnostics[group_index]["max_component_size"],
                }} if subgroup_mode == "artifact_complete_link_v1" else {}),
                "source_diversity": diversity_details,
                "pairwise_cohesion": pairwise_cohesion,
                "promotion_block_reasons": promotion_block_reasons,
                "top_terms": merged_top_terms,
                "top_concepts": keywords,
                "source_distribution": Counter(ev["source_id"] for ev in evidence),
                "time_span": {
                    "first_seen_at": first_seen.isoformat(),
                    "last_seen_at": last_seen.isoformat(),
                },
                "change_points": {
                    "breakpoints": temporal["breakpoints"],
                    "last_breakpoint_at": temporal["last_breakpoint_at"],
                },
                "april_fools_guard": april_fools,
                "scores": {
                    "burst_score": burst_score,
                    "velocity_score": temporal["velocity_score"],
                    "acceleration_score": temporal["acceleration_score"],
                    "coherence_score": coherence_score,
                    "novelty_score": novelty_score,
                    "source_diversity_score": source_diversity,
                    "freshness_score": freshness_score,
                    "evidence_strength_score": evidence_strength,
                    "change_point_strength": temporal["change_point_strength"],
                    "raw_signal_score": raw_signal_score,
                    "signal_score": signal_score,
                },
            },
        }
        (stable if stage == "stable" else emerging).append(payload)
    # Слияния кандидатов здесь больше нет (удалено 16.08.2026, решение владельца).
    #
    # Оно не могло сработать НИ РАЗУ по построению, и это арифметика, а не наблюдение:
    # `groups` выше — связные компоненты, а компоненты РАЗБИВАЮТ множество кластеров,
    # поэтому у любых двух кандидатов одного прогона doc_ids и semantic_cluster_ids не
    # пересекаются никогда. В предикате слияния эти два члена весили 0.28 и 0.22, то
    # есть ровно половину, и были тождественно нулевыми: потолок 0.50 при пороге 0.72
    # (0.58 у ai_trends). Единственный достижимый путь — совпадение концептов и
    # заголовка (0.6/0.45/0.4) — тоже не срабатывал. Факт сходился с формулой:
    # signals_merged = 0 у всех шести воркспейсов за всю историю наблюдений.
    #
    # Цена была не нулевой: цикл O(k²) при k = 5091 emerging у disruption давал ~13 млн
    # сравнений пар и забирал около 40% времени прогона (профиль 16.08.2026) ради
    # решения, исход которого предопределён.
    #
    # Если слияние понадобится снова, чинить надо не порог, а вход: пока кандидаты
    # строятся разбиением, любой предикат на пересечении их документов будет
    # тождественным нулём. Соседний `_merge_semantic_candidates` уровнем ниже работает
    # именно потому, что у него есть косинус центроидов, а он на дизъюнктных множествах
    # нулю не равен.
    return stable, emerging


def revalidate_supported_practice(
    item: dict[str, Any], verdict: dict[str, Any], posts: list[ClusterPost],
    cfg: dict[str, Any],
) -> dict[str, Any] | None:
    """Reapply existing subgroup gates to exactly the verified artifact units.

    The verifier quotes the fullest text in each unit, while the trend series uses
    its first observation. Retain every raw copy of a supported unit so dates and
    source balance are computed by the normal signal pipeline.
    """
    if (item.get("workspace_id") != "design" or verdict.get("status") != "verified"
            or cfg.get("trend_cluster_subgroup_mode") != "artifact_complete_link_v1"):
        return None
    evidence = verdict.get("evidence")
    if not isinstance(evidence, list) or len(evidence) < 2:
        return None
    supported_ids = [entry.get("doc_id") for entry in evidence if isinstance(entry, dict)]
    if (len(supported_ids) != len(evidence)
            or any(not isinstance(doc_id, str) or not doc_id for doc_id in supported_ids)
            or len(set(supported_ids)) != len(supported_ids)):
        return None

    try:
        document_ids = {doc["id"] for doc in candidate_documents(item, posts)}
        wanted = set(item["doc_ids"])
        selected = [post for post in posts if post.post_id in wanted and post.workspace_id == "design"]
        artifacts = independent_artifact_groups(selected)
    except (KeyError, ValueError, TypeError, AttributeError):
        return None
    if not set(supported_ids) <= document_ids:
        return None

    supported_posts: list[ClusterPost] = []
    covered_ids: set[str] = set()
    for artifact in artifacts:
        representatives = {post.post_id for post in artifact} & document_ids
        if len(representatives) != 1:
            return None
        representative = next(iter(representatives))
        if representative in supported_ids:
            covered_ids.add(representative)
            supported_posts.extend(artifact)
    if covered_ids != set(supported_ids):
        return None

    # _signal_results owns the artifact representatives, complete-link groups,
    # source balance, temporal series, score, and stage thresholds.
    subset_semantic = _semantic_results(
        supported_posts, [[post] for post in supported_posts], [],
    )
    # This is an assessment, not persistence: retain weak results so the gate
    # can record why the verified subset did not meet promotion thresholds.
    stable, emerging = _signal_results(
        subset_semantic, [], [], {**cfg, "persist_weak_signals": True},
    )
    results = [*stable, *emerging]
    if len(results) != 1 or set(results[0]["doc_ids"]) != {
        post.post_id for post in supported_posts
    }:
        return None
    result = results[0]
    result["signal_key"] = item["signal_key"]
    result["existing_id"] = item.get("existing_id")
    result["workspace_id"] = item["workspace_id"]
    result["semantic_cluster_ids"] = item.get("semantic_cluster_ids", [])
    return result


async def _lifecycle_updates(
    session: AsyncSession,
    workspace_id: str | None,
    touched_semantic: set[str],
    touched_trends: set[str],
    touched_emerging: set[str],
    cluster_cfg: dict[str, Any],
) -> None:
    await session.execute(
        text(
            """
            UPDATE semantic_clusters SET lifecycle_state = 'archived', updated_at = NOW()
            WHERE (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text))
              AND id <> ALL(:touched) AND detected_at < :archive_cutoff AND lifecycle_state <> 'archived'
            """
        ),
        {
            "workspace_id": workspace_id,
            "touched": list(touched_semantic),
            "archive_cutoff": datetime.now(UTC)
            - timedelta(hours=int(cluster_cfg["semantic_cluster_archive_hours"])),
        },
    )
    await session.execute(
        text(
            """
            UPDATE semantic_clusters SET lifecycle_state = 'cooling', updated_at = NOW()
            WHERE (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text))
              AND id <> ALL(:touched) AND detected_at < :cooling_cutoff AND detected_at >= :archive_cutoff
              AND lifecycle_state NOT IN ('cooling','archived')
            """
        ),
        {
            "workspace_id": workspace_id,
            "touched": list(touched_semantic),
            "cooling_cutoff": datetime.now(UTC)
            - timedelta(hours=int(cluster_cfg["semantic_cluster_cooling_hours"])),
            "archive_cutoff": datetime.now(UTC)
            - timedelta(hours=int(cluster_cfg["semantic_cluster_archive_hours"])),
        },
    )
    await session.execute(
        text(
            "UPDATE trend_clusters SET signal_stage = 'fading', updated_at = NOW() WHERE (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text)) AND id <> ALL(:touched) AND detected_at < NOW() - INTERVAL '7 days' AND signal_stage <> 'fading'"
        ),
        {"workspace_id": workspace_id, "touched": list(touched_trends)},
    )
    await session.execute(
        text(
            "UPDATE emerging_signals SET signal_stage = 'fading', updated_at = NOW() WHERE (CAST(:workspace_id AS text) IS NULL OR workspace_id = CAST(:workspace_id AS text)) AND NOT starts_with(COALESCE(signal_key, ''), 'claim-evidence:') AND id <> ALL(:touched) AND detected_at < NOW() - INTERVAL '7 days' AND signal_stage <> 'fading'"
        ),
        {"workspace_id": workspace_id, "touched": list(touched_emerging)},
    )


def _golden_metrics(semantic_map: dict[str, str], trend_map: dict[str, str]) -> dict[str, Any]:
    """Accuracies against the labelled set, or nothing at all if it is unreadable.

    The default path moved out of ``tests/`` on 2026-08-16. Prod images ship no tests/
    directory — ``/app/tests`` does not exist in the admin image at all — so the old
    default made ``path.exists()`` False on every production run and this function
    returned ``{}`` silently. The three accuracies were therefore absent from every row
    of ``cluster_runs.metrics`` ever written, and nothing said so. ``config/`` is copied
    into both the admin and the worker image, so the set now ships with the code.

    Every failure below is logged. A metric that cannot be computed must say so — a
    silent ``{}`` is indistinguishable from a healthy run, which is how this went
    unnoticed for months.
    """
    path = Path(
        _cfg(
            get_settings().cluster_evaluation_fixture_path,
            "config/cluster_golden_set.json",
        )
    )
    if not path.exists():
        logger.warning(
            "golden set not found at %s; same_story/different_story/same_trend "
            "accuracies will be absent from cluster_runs.metrics",
            path,
        )
        return {}
    try:
        fixture = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        logger.exception("golden set at %s is unreadable; accuracies will be absent", path)
        return {}
    # A pair counts only when BOTH of its ids exist in this run's map. Without that
    # guard the set silently scores itself: the labelled ids belong to one workspace,
    # every other workspace resolves both sides to None, and `None == None` is True —
    # so a design run would have reported 100% on disruption's pairs while measuring
    # nothing at all. different_story fails the same way in the opposite direction
    # (None != None is False, so every unrelated pair reads as an error).
    scored = {
        "same_story_accuracy": (
            fixture.get("same_story", []),
            semantic_map,
            lambda x, y: x == y,
        ),
        "different_story_accuracy": (
            fixture.get("different_story", []),
            semantic_map,
            lambda x, y: x != y,
        ),
        "same_trend_accuracy": (
            fixture.get("same_trend", []),
            trend_map,
            lambda x, y: x == y,
        ),
    }
    out: dict[str, Any] = {}
    for name, (pairs, lookup, correct) in scored.items():
        resolved = [(lookup[a], lookup[b]) for a, b in pairs if a in lookup and b in lookup]
        out[f"{name.removesuffix('_accuracy')}_pairs"] = len(resolved)
        if len(resolved) < _GOLDEN_MIN_PAIRS:
            logger.warning(
                "golden set category for %s resolves to %d of %d pairs in this run "
                "(< %d); accuracy not emitted",
                name,
                len(resolved),
                len(pairs),
                _GOLDEN_MIN_PAIRS,
            )
            continue
        out[name] = round(sum(1 for x, y in resolved if correct(x, y)) / len(resolved), 4)
    return out


def _artifact_split_metrics(
    semantic: list[dict[str, Any]],
    stable: list[dict[str, Any]],
    emerging: list[dict[str, Any]],
) -> dict[str, Any]:
    """Over-splitting, measured against provenance instead of against a threshold.

    The question "was one story torn apart?" needs a definition of *one story* that
    does not come from the clustering itself, or the metric only restates its own
    input. Provenance supplies one: posts sharing a canonical URL, or an identical
    headline within 72h, are the same underlying artifact — established by identity,
    not by cosine. So if they land in two clusters, that is over-splitting by
    construction, with no labelled set required.

    Why this is not the trap ``over_merge_rate`` fell into. At the trend stage the
    grouping is the transitive closure of "cosine >= threshold" (``_components``), and
    its only escape hatch — ``trend_cluster_max_gap_hours`` — is 336-720h against an
    archive window of 96-336h, so it can never bind. Any metric phrased in terms of
    that same cosine is therefore pinned at a constant. Artifact identity is
    independent of it, and can move.

    Measured 2026-08-16 over 6204 real artifact groups (73172 clustered posts):
    cluster-level 0.1122 overall, ranging 0.0413 (ai_trends) to 0.5072
    (ai_products_media); trend-level 0.0761, ranging 0.0 (ai_research) to 0.2600
    (design). Both vary by a factor of ten across workspaces, which is what a
    quality metric has to do to be worth reading.

    The counts ship alongside the rates on purpose: a rate of 0.0 over an empty
    denominator means "nothing to measure", not "nothing is broken", and the whole
    class of bug being fixed here is the two being indistinguishable.
    """
    posts = [
        ProvenancePost(
            post_id=post.post_id,
            source_id=post.source_id,
            published_at=post.published_at,
            url=post.url,
            title=post.title,
        )
        for item in semantic
        for post in (item.get("posts") or [])
    ]
    groups = exact_artifact_groups(posts)

    cluster_of = {
        post_id: item["cluster_id"]
        for item in semantic
        for post_id in item.get("doc_ids") or []
    }
    signal_of = {
        semantic_id: item.get("signal_id") or ""
        for item in [*stable, *emerging]
        for semantic_id in item.get("semantic_cluster_ids") or []
    }

    split_clusters = 0
    trend_eligible = 0
    split_trends = 0
    for group in groups:
        clusters = {cluster_of.get(post.post_id) for post in group}
        clusters.discard(None)
        if len(clusters) > 1:
            split_clusters += 1
        # Only artifacts with at least two posts actually promoted into a signal can
        # show trend-level fragmentation; the rest would count un-promoted posts as
        # splits, which is coverage, not splitting.
        signals = {signal_of.get(cluster) for cluster in clusters}
        signals.discard(None)
        signals.discard("")
        promoted = sum(
            1
            for post in group
            if signal_of.get(cluster_of.get(post.post_id) or "")
        )
        if promoted >= 2:
            trend_eligible += 1
            if len(signals) > 1:
                split_trends += 1

    return {
        "same_artifact_groups": len(groups),
        "same_artifact_cluster_split_rate": round(split_clusters / max(len(groups), 1), 4),
        "same_artifact_trend_groups": trend_eligible,
        "same_artifact_trend_split_rate": round(split_trends / max(trend_eligible, 1), 4),
    }


def _metrics(
    semantic: list[dict[str, Any]],
    stable: list[dict[str, Any]],
    emerging: list[dict[str, Any]],
    cluster_cfg: dict[str, Any],
) -> dict[str, Any]:
    """Quality numbers for one run, stored in cluster_runs.metrics.

    A metric earns its place only if some input makes it alarm. Three failed that test
    and were dropped on 2026-08-16, measured against live clusters of all six
    workspaces:

    * ``semantic_cluster_purity`` — mean coherence. A one-post cluster's centroid *is*
      its only vector, so its coherence is exactly 1.0 (all 7837 singletons measured at
      1.0000), and multi-post clusters only form above the dedupe threshold, bottoming
      out at 0.9353. The floor is set by the threshold itself, so the mean cannot go low.
    * ``over_merge_rate`` — share below ``dedupe_threshold - 0.08`` (0.84). Clusters are
      built only from pairs at cosine >= 0.92, and 0 of 9520 landed under that line.
    * ``empty_low_evidence_cluster_rate`` — failed the mirror-image test: it could never
      read calm. Evidence is capped by construction (top-5 per cluster, [:2] per member,
      [:6] per signal) while most groups are two singleton clusters, so it measured
      0.83-0.99 across every workspace at both levels — 0.8696 over semantic clusters
      and 0.8335 over emerging signals for disruption, 0.9972/0.9851 for ai_trends.
      Restricting it to signals, the one scope where it is not a restatement of
      ``singleton_cluster_share``, left it just as saturated. A number pinned near 1.0
      carries no more information than one pinned at 0.0.

    ``singleton_cluster_share`` was named ``over_split_rate`` until the same date. It
    counts one-post clusters, but the semantic stage is near-duplicate dedup: a post
    with no near-twin *must* end up alone, so a high value is the design working rather
    than a fault. It also tracks volume, not quality — the largest workspace scores best
    (disruption 0.87) and the smallest worst (ai_trends 0.96, ai_products_media 0.98).
    Real over-splitting is measured by the two ``same_artifact_*_split_rate`` metrics
    instead; see _artifact_split_metrics.

    ``source_monoculture_rate`` used to run over every cluster, where it was the same
    fact a third time: a one-post cluster is single-source by definition, so it tracked
    ``singleton_cluster_share`` to within 104 clusters out of 9520. Its denominator is
    now multi-post clusters only, which turns it into the question actually worth
    asking — of the clusters that did gather several posts, how many are still one
    outlet talking to itself. That version ranges 0.0651 (disruption) to 0.8190
    (design) instead of sitting flat at 0.87-0.99.
    """
    semantic_total = max(len(semantic), 1)
    multi_post = [item for item in semantic if item["post_count"] > 1]
    quality = {
        "singleton_cluster_share": round(
            sum(1 for item in semantic if item["post_count"] == 1) / semantic_total, 4
        ),
        "trend_duplication_rate": round(
            (
                len([" ".join(_terms(item["title"])) for item in stable])
                - len(set(" ".join(_terms(item["title"])) for item in stable))
            )
            / max(len(stable), 1),
            4,
        ),
        "multi_post_clusters": len(multi_post),
        "source_monoculture_rate": round(
            sum(1 for item in multi_post if item["source_count"] <= 1) / max(len(multi_post), 1),
            4,
        ),
        **_artifact_split_metrics(semantic, stable, emerging),
    }
    semantic_map = {doc_id: item["cluster_id"] for item in semantic for doc_id in item["doc_ids"]}
    trend_map = {
        semantic_id: item.get("signal_id", "")
        for item in [*stable, *emerging]
        for semantic_id in item["semantic_cluster_ids"]
    }
    quality.update(_golden_metrics(semantic_map, trend_map))
    return quality


def _thresholds_from_cfg(cluster_cfg: dict[str, Any]) -> dict[str, Any]:
    return {
        "semantic_similarity": cluster_cfg["semantic_dedupe_similarity_threshold"],
        "semantic_gap_hours": cluster_cfg["semantic_dedupe_max_gap_hours"],
        "semantic_merge_enabled": cluster_cfg["semantic_merge_enabled"],
        "semantic_merge_similarity_threshold": cluster_cfg["semantic_merge_similarity_threshold"],
        "semantic_merge_title_overlap_threshold": cluster_cfg[
            "semantic_merge_title_overlap_threshold"
        ],
        "semantic_merge_concept_overlap_threshold": cluster_cfg[
            "semantic_merge_concept_overlap_threshold"
        ],
        "semantic_merge_max_gap_hours": cluster_cfg["semantic_merge_max_gap_hours"],
        "trend_similarity": cluster_cfg["trend_cluster_similarity_threshold"],
        "trend_gap_hours": cluster_cfg["trend_cluster_max_gap_hours"],
        "stable_threshold": cluster_cfg["trend_cluster_stable_threshold"],
        "emerging_threshold": cluster_cfg["trend_cluster_emerging_threshold"],
        "min_source_diversity": cluster_cfg["trend_cluster_min_source_diversity"],
        "source_diversity_mode": cluster_cfg.get("trend_cluster_source_diversity_mode", "legacy"),
        "subgroup_mode": cluster_cfg.get("trend_cluster_subgroup_mode", "legacy"),
        "subgroup_auto_promote": bool(cluster_cfg.get("trend_cluster_subgroup_auto_promote", False)),
        "practice_verification": cluster_cfg.get("trend_cluster_practice_verification", "disabled"),
        "practice_max_per_run": cluster_cfg.get("trend_cluster_practice_max_per_run", 20),
        "practice_max_seconds": cluster_cfg.get("trend_cluster_practice_max_seconds", 240),
        "require_pairwise_cohesion": cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False),
        "min_evidence_count": cluster_cfg["cluster_min_evidence_count"],
        "signal_short_window_hours": cluster_cfg["signal_short_window_hours"],
        "signal_baseline_window_days": cluster_cfg["signal_baseline_window_days"],
        "signal_velocity_weight": cluster_cfg["signal_velocity_weight"],
        "signal_acceleration_weight": cluster_cfg["signal_acceleration_weight"],
        # change_point_method / _penalty отсюда убраны 16.08.2026: они записывались в
        # cluster_runs.thresholds как параметры прогона, хотя ветка ruptures, которую
        # они настраивали, не исполнялась ни разу. См. докстроку _detect_change_points.
        "change_point_min_size": cluster_cfg["change_point_min_size"],
        "change_point_recent_hours": cluster_cfg["change_point_recent_hours"],
        "persist_weak_signals": cluster_cfg["persist_weak_signals"],
        "weak_signal_min_score": cluster_cfg["weak_signal_min_score"],
        "weak_signal_min_confidence": cluster_cfg["weak_signal_min_confidence"],
        "weak_signal_min_source_diversity": cluster_cfg["weak_signal_min_source_diversity"],
        "weak_signal_min_source_count": cluster_cfg["weak_signal_min_source_count"],
        "signal_min_source_count": cluster_cfg["signal_min_source_count"],
    }


def _weak_gate_reason(
    signal_score: float,
    confidence: float,
    source_diversity: float,
    source_count: int,
    cluster_cfg: dict[str, Any],
) -> str:
    reasons: list[str] = []
    if signal_score < float(cluster_cfg.get("weak_signal_min_score", 0.42)):
        reasons.append("score")
    if confidence < float(cluster_cfg.get("weak_signal_min_confidence", 0.52)):
        reasons.append("confidence")
    if source_diversity < float(cluster_cfg.get("weak_signal_min_source_diversity", 0.2)):
        reasons.append("source_diversity")
    if source_count < int(cluster_cfg.get("weak_signal_min_source_count", 1)):
        reasons.append("source_count")
    return ",".join(reasons)


async def _persist_weak_snapshots(
    session: AsyncSession,
    *,
    run_id: str,
    snapshots: list[dict[str, Any]],
    cluster_cfg: dict[str, Any],
) -> int:
    """RSI Фаза 0: bulk-insert снимков weak-кандидатов. Idempotent по (run_id, signal_key)."""
    if not snapshots:
        return 0
    weak_thresholds = {
        "weak_signal_min_score": cluster_cfg.get("weak_signal_min_score"),
        "weak_signal_min_confidence": cluster_cfg.get("weak_signal_min_confidence"),
        "weak_signal_min_source_diversity": cluster_cfg.get("weak_signal_min_source_diversity"),
        "weak_signal_min_source_count": cluster_cfg.get("weak_signal_min_source_count"),
        "persist_weak_signals": cluster_cfg.get("persist_weak_signals"),
        "source_diversity_mode": cluster_cfg.get("trend_cluster_source_diversity_mode", "legacy"),
        "subgroup_mode": cluster_cfg.get("trend_cluster_subgroup_mode", "legacy"),
        "subgroup_auto_promote": bool(cluster_cfg.get("trend_cluster_subgroup_auto_promote", False)),
        "practice_verification": cluster_cfg.get("trend_cluster_practice_verification", "disabled"),
        "require_pairwise_cohesion": cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False),
        "pairwise_similarity": cluster_cfg.get("trend_cluster_similarity_threshold"),
        "pairwise_max_gap_hours": cluster_cfg.get("trend_cluster_max_gap_hours"),
    }
    thresholds_json = json.dumps(weak_thresholds, sort_keys=True, default=str)
    threshold_version = _digest(thresholds_json, "thr")
    detected_at = datetime.now(UTC)
    written = 0
    for snap in snapshots:
        await session.execute(
            text(
                """
                INSERT INTO weak_signal_snapshots (
                    id, run_id, workspace_id, signal_key, title, stage, suppressed, suppression_reason,
                    signal_score, confidence, burst_score, source_diversity, source_count, doc_count,
                    velocity_score, acceleration_score, keywords, thresholds, threshold_version,
                    judge_verdict, detected_at, created_at, updated_at
                ) VALUES (
                    :id, :run_id, :workspace_id, :signal_key, :title, :stage, :suppressed, :suppression_reason,
                    :signal_score, :confidence, :burst_score, :source_diversity, :source_count, :doc_count,
                    :velocity_score, :acceleration_score, CAST(:keywords AS jsonb), CAST(:thresholds AS jsonb),
                    :threshold_version, NULL, :detected_at, NOW(), NOW()
                ) ON CONFLICT (id) DO NOTHING
                """
            ),
            {
                "id": _digest(f"{run_id}|{snap['signal_key']}", "weaksnap"),
                "run_id": run_id,
                "workspace_id": snap["workspace_id"],
                "signal_key": snap["signal_key"],
                "title": snap.get("title"),
                "stage": snap["stage"],
                "suppressed": bool(snap["suppressed"]),
                "suppression_reason": snap.get("suppression_reason"),
                "signal_score": float(snap.get("signal_score", 0.0)),
                "confidence": float(snap.get("confidence", 0.0)),
                "burst_score": float(snap.get("burst_score", 0.0)),
                "source_diversity": float(snap.get("source_diversity", 0.0)),
                "source_count": int(snap.get("source_count", 0)),
                "doc_count": int(snap.get("doc_count", 0)),
                "velocity_score": float(snap.get("velocity_score", 0.0)),
                "acceleration_score": float(snap.get("acceleration_score", 0.0)),
                "keywords": json.dumps(snap.get("keywords", [])),
                "thresholds": thresholds_json,
                "threshold_version": threshold_version,
                "detected_at": detected_at,
            },
        )
        written += 1
    return written


def _stable_signal_id(item: dict[str, Any]) -> str:
    return item.get("existing_id") or _digest(item["signal_key"], "trend")


async def _load_existing_briefs(
    session: AsyncSession, ids: list[str]
) -> dict[str, dict[str, Any]]:
    if not ids:
        return {}
    result = await session.execute(
        text(
            "SELECT id, title, title_ru, insight, opportunity "
            "FROM trend_clusters WHERE id = ANY(:ids)"
        ),
        {"ids": ids},
    )
    return {row["id"]: dict(row) for row in result.mappings().all()}


async def _enrich_stable_briefs(
    session: AsyncSession, stable: list[dict[str, Any]]
) -> None:
    """Attach Russian ``title_ru``/``insight``/``opportunity`` to stable clusters.

    Falls back to plain Russian defaults so persistence never depends on the LLM,
    reuses stored briefs when the English title is unchanged, and caps how many
    fresh wormsoft calls run per pass.
    """
    # Defaults first: persistence stays correct even if generation is off or fails.
    for item in stable:
        item.setdefault("title_ru", None)
        item.setdefault(
            "insight",
            f"{item.get('independent_artifact_count', len(item.get('doc_ids') or []))} материалов из "
            f"{int(item.get('source_count') or 0)} источников.",
        )
        item.setdefault("opportunity", "")

    # Проверенный claim нельзя заменить непроверенной переформулировкой.
    brief_candidates = [
        item for item in stable
        if item.get("explainability", {}).get("practice_change", {}).get("status") != "verified"
    ]
    settings = get_settings()
    if not brief_candidates or not bool(getattr(settings, "trend_brief_enabled", True)):
        return

    by_id = {_stable_signal_id(item): item for item in brief_candidates}
    existing = await _load_existing_briefs(session, list(by_id))

    pending: list[dict[str, Any]] = []
    for signal_id, item in by_id.items():
        cur = existing.get(signal_id)
        en_title = str(item.get("title") or "").strip()
        if cur and cur.get("title_ru") and str(cur.get("title") or "").strip() == en_title:
            item["title_ru"] = cur["title_ru"]
            if cur.get("insight"):
                item["insight"] = cur["insight"]
            item["opportunity"] = cur.get("opportunity") or ""
        else:
            pending.append(item)

    cap = max(0, int(getattr(settings, "trend_brief_max_per_run", 20)))
    to_generate = pending[:cap]
    if len(pending) > len(to_generate):
        logger.info(
            "Trend brief generation capped at %s of %s pending clusters this run",
            len(to_generate),
            len(pending),
        )
    if not to_generate:
        return

    from worker.chains.cluster_brief_chain import ClusterBriefChain
    from worker.llm_router_client import LLMRouterClient

    client = LLMRouterClient(redis=None, service_name="worker")
    chain = ClusterBriefChain(client)
    try:
        for item in to_generate:
            evidence_titles = [
                str(ev.get("title") or "").strip()
                for ev in (item.get("evidence") or [])
                if isinstance(ev, dict) and str(ev.get("title") or "").strip()
            ]
            brief = await chain.run(
                title=str(item.get("title") or ""),
                keywords=item.get("keywords") or [],
                evidence_titles=evidence_titles,
            )
            if brief:
                item["title_ru"] = brief["title_ru"]
                item["insight"] = brief["insight"] or item["insight"]
                item["opportunity"] = brief["opportunity"]
    finally:
        await client.close()


async def _persist_signal_outputs(
    session: AsyncSession,
    *,
    run_id: str,
    workspace_id: str | None,
    stable: list[dict[str, Any]],
    emerging: list[dict[str, Any]],
    cluster_cfg: dict[str, Any],
) -> tuple[set[str], set[str]]:
    touched_trends: set[str] = set()
    touched_emerging: set[str] = set()

    try:
        await _enrich_stable_briefs(session, stable)
    except Exception:
        logger.exception("Trend brief enrichment failed; falling back to plain titles")

    trend_series_rows: list[dict[str, Any]] = []
    emerging_series_rows: list[dict[str, Any]] = []
    bucket_hours = int(cluster_cfg["signal_short_window_hours"])

    for item in stable:
        signal_id = await _upsert_signal(session, "trend_clusters", run_id, item)
        item["signal_id"] = signal_id
        touched_trends.add(signal_id)
        trend_series_rows.extend(
            _series_rows_for_posts(
                workspace_id=item["workspace_id"],
                entity_kind="trend",
                entity_id=signal_id,
                posts=item.get("series_posts") or [],
                bucket_hours=bucket_hours,
            )
        )
    for item in emerging:
        signal_id = await _upsert_signal(session, "emerging_signals", run_id, item)
        item["signal_id"] = signal_id
        touched_emerging.add(signal_id)
        emerging_series_rows.extend(
            _series_rows_for_posts(
                workspace_id=item["workspace_id"],
                entity_kind="emerging",
                entity_id=signal_id,
                posts=item.get("series_posts") or [],
                bucket_hours=bucket_hours,
            )
        )

    await _replace_signal_series(
        session, workspace_id=workspace_id or "", entity_kind="trend", rows=trend_series_rows
    )
    await _replace_signal_series(
        session, workspace_id=workspace_id or "", entity_kind="emerging", rows=emerging_series_rows
    )
    return touched_trends, touched_emerging


async def _run_signal_analysis_core(
    session: AsyncSession,
    *,
    workspace_id: str | None,
    run_id: str,
    cluster_cfg: dict[str, Any],
    semantic: list[dict[str, Any]],
) -> tuple[
    list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], dict[str, Any], set[str], set[str]
]:
    series_by_semantic = await _load_series(
        session,
        workspace_id=workspace_id,
        entity_kind="semantic",
        entity_ids=[item["cluster_id"] for item in semantic],
    )
    # Subgroup revalidation must see old signals touching the actually processed
    # posts, even when their detected_at is older than the current gap window.
    processed_doc_ids = {post.post_id for item in semantic for post in item.get("posts") or []}
    if cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1":
        if not workspace_id:
            raise ValueError("subgroup mode requires one workspace_id")
        existing_trends = await _existing_for_subgroups(
            session, "trend_clusters", workspace_id, processed_doc_ids,
            columns="id, workspace_id, cluster_key, doc_ids, explainability",
        )
        existing_emerging = await _existing_for_subgroups(
            session, "emerging_signals", workspace_id, processed_doc_ids,
            columns="id, workspace_id, signal_key, doc_ids, explainability",
        )
    else:
        existing_trends = await _existing(
            session, "trend_clusters", workspace_id,
            int(cluster_cfg["trend_cluster_max_gap_hours"]),
            columns="id, workspace_id, cluster_key, doc_ids",
        )
        existing_emerging = await _existing(
            session, "emerging_signals", workspace_id,
            int(cluster_cfg["trend_cluster_max_gap_hours"]),
            columns="id, workspace_id, signal_key, doc_ids",
        )
    # У тезисов отдельный lifecycle. Совпадение документов не делает
    # такую запись предшественником обычного кластера.
    existing_emerging = [
        row for row in existing_emerging
        if not str(row.get("signal_key") or "").startswith("claim-evidence:")
    ]
    weak_snapshots: list[dict[str, Any]] = []
    rejected_trends: list[dict[str, Any]] = []
    subgroup_diagnostics: list[dict[str, Any]] = []
    stable, emerging = _signal_results(
        semantic,
        existing_trends,
        existing_emerging,
        cluster_cfg,
        signal_series_by_id=series_by_semantic,
        weak_snapshots_out=weak_snapshots,
        rejected_trends_out=rejected_trends,
        subgroup_diagnostics_out=subgroup_diagnostics,
    )
    practice_summary = {}
    if workspace_id == "design" and (
        cluster_cfg.get("trend_cluster_subgroup_mode") == "artifact_complete_link_v1"
        and cluster_cfg.get("trend_cluster_practice_verification") == "grounded_change_v1"
    ):
        cache = []
        for row in [*existing_trends, *existing_emerging]:
            exp = row.get("explainability") or {}
            if isinstance(exp, str):
                exp = json.loads(exp)
            if isinstance(exp, dict) and isinstance(exp.get("practice_change"), dict):
                cache.append(exp["practice_change"])
        practice_summary = await evaluate_candidates(
            stable, emerging,
            posts=[post for item in semantic for post in item.get("posts") or []],
            cfg=cluster_cfg, cache=cache,
            revalidator=revalidate_supported_practice,
        )
        promoted_keys = {
            item["signal_key"] for item in [*stable, *emerging]
            if item["signal_stage"] in {"stable", "emerging"}
        }
        weak_snapshots = [
            snapshot for snapshot in weak_snapshots if snapshot["signal_key"] not in promoted_keys
        ]
    touched_trends, touched_emerging = await _persist_signal_outputs(
        session,
        run_id=run_id,
        workspace_id=workspace_id,
        stable=stable,
        emerging=emerging,
        cluster_cfg=cluster_cfg,
    )
    retired_emerging = (
        await retire_subgroup_parents(
            session, workspace_id, existing_emerging,
            processed_doc_ids,
            touched_emerging, run_id,
        )
        if cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1"
        and workspace_id else 0
    )
    retracted_ids = (
        await retract_trends(
            session, workspace_id=workspace_id, run_id=run_id,
            rejected=rejected_trends, retained_ids=touched_trends,
        )
        if rejected_trends and workspace_id
        else []
    )
    weak_snapshots_captured = await _persist_weak_snapshots(
        session,
        run_id=run_id,
        snapshots=weak_snapshots,
        cluster_cfg=cluster_cfg,
    )
    quality = _metrics(semantic, stable, emerging, cluster_cfg)
    summary = {
        **practice_summary,
        "stable_trends_created_or_updated": len(stable),
        "emerging_signals_created_or_updated": len(emerging),
        "change_points_detected": sum(
            int(item.get("change_point_count") or 0) for item in [*stable, *emerging]
        ),
        "signals_promoted_to_emerging": sum(
            1 for item in emerging if item.get("signal_stage") == "emerging"
        ),
        "signals_promoted_to_stable": sum(
            1 for item in stable if item.get("signal_stage") == "stable"
        ),
        "weak_snapshots_captured": weak_snapshots_captured,
        "trends_retracted": len(retracted_ids),
        **({"emerging_parents_retired": retired_emerging}
           if cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1"
           else {}),
        **({"subgroup_components_truncated": sum(
            1 for diagnostic in subgroup_diagnostics if diagnostic["truncated"]
        )} if cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1"
           else {}),
    }
    quality["change_points_detected"] = summary["change_points_detected"]
    return stable, emerging, summary, quality, touched_trends, touched_emerging


async def run_semantic_clustering(workspace_id: str | None = None) -> dict[str, Any]:
    qdrant = QdrantFrontierClient()
    from shared.db import get_session_factory

    async with get_session_factory()() as session:
        cluster_cfg = await _cluster_settings(session, workspace_id)
        run_id = await _create_run(
            session, workspace_id, _thresholds_from_cfg(cluster_cfg), stage="full"
        )
        await session.commit()
        qdrant_index = {"indexed": 0, "failed": 0, "skipped": 0}
        qdrant_retracted = 0
        try:
            rows = await _fetch_posts(
                session,
                workspace_id,
                max(
                    int(cluster_cfg["semantic_cluster_window_days"]),
                    int(cluster_cfg["trend_cluster_window_days"]),
                ),
                max(int(cluster_cfg["semantic_cluster_max_posts"]), 50),
                source_reserve=max(0, int(cluster_cfg["semantic_cluster_source_reserve"])),
            )
            posts = _posts_from_docs(
                rows, await qdrant.fetch_documents([row["id"] for row in rows])
            )
            semantic = _semantic_results(
                posts,
                _components(
                    posts,
                    float(cluster_cfg["semantic_dedupe_similarity_threshold"]),
                    int(cluster_cfg["semantic_dedupe_max_gap_hours"]),
                ),
                # _semantic_identity reads exactly these five; the rest of the row is
                # wide jsonb (evidence, explainability, representative_evidence) that
                # nothing here touches. _load_semantic_state still needs the full row.
                await _existing(
                    session,
                    "semantic_clusters",
                    workspace_id,
                    int(cluster_cfg["semantic_cluster_archive_hours"]),
                    columns="id, workspace_id, cluster_key, title, top_concepts, doc_ids",
                ),
            )
            semantic, merged_semantic = _merge_semantic_candidates(semantic, cluster_cfg)
            touched_semantic: set[str] = set()
            semantic_series_rows: list[dict[str, Any]] = []
            for item in semantic:
                cluster_id = await _upsert_semantic(session, run_id, item, item.get("existing_id"))
                item["cluster_id"] = cluster_id
                touched_semantic.add(cluster_id)
                semantic_series_rows.extend(
                    _series_rows_for_posts(
                        workspace_id=item["workspace_id"],
                        entity_kind="semantic",
                        entity_id=cluster_id,
                        posts=item["posts"],
                        bucket_hours=int(cluster_cfg["signal_short_window_hours"]),
                    )
                )
            await _replace_signal_series(
                session,
                workspace_id=workspace_id or "",
                entity_kind="semantic",
                rows=semantic_series_rows,
            )
            await session.commit()

            stable, emerging, signal_summary, quality, touched_trends, touched_emerging = (
                await _run_signal_analysis_core(
                    session,
                    workspace_id=workspace_id,
                    run_id=run_id,
                    cluster_cfg=cluster_cfg,
                    semantic=semantic,
                )
            )

            # Provenance post-pass: ECHO_OF edges + originator fill (best-effort; the
            # UPDATEs ride the commit below and a Neo4j failure never breaks clustering).
            try:
                from worker.integrations.neo4j_client import Neo4jFrontierClient

                _neo4j = Neo4jFrontierClient()
                try:
                    _echoes = [edge for item in semantic for edge in item.get("_echo_edges", [])]
                    if _echoes:
                        logger.info(
                            "provenance echo edges run_id=%s count=%d",
                            run_id,
                            await _neo4j.upsert_echo_edges(_echoes),
                        )
                    _filled = (
                        await _apply_originators(session, _neo4j, semantic, "semantic_clusters")
                        + await _apply_originators(session, _neo4j, stable, "trend_clusters")
                        + await _apply_originators(session, _neo4j, emerging, "emerging_signals")
                    )
                    if _filled:
                        logger.info(
                            "provenance originators filled run_id=%s count=%d", run_id, _filled
                        )
                finally:
                    await _neo4j.close()
            except Exception:
                logger.exception("provenance post-pass failed (non-fatal) run_id=%s", run_id)

            await _lifecycle_updates(
                session,
                workspace_id,
                touched_semantic,
                touched_trends,
                touched_emerging,
                cluster_cfg,
            )
            summary = {
                "post_candidates": len(posts),
                "semantic_clusters_created_or_updated": len(semantic),
                "semantic_clusters_merged": merged_semantic,
                **signal_summary,
            }
            await _finish_run(session, run_id, "success", summary, quality)
            await session.commit()
            qdrant_index = await _index_trend_clusters_in_qdrant(
                qdrant, run_id=run_id, stable=stable
            )
            if workspace_id and (
                cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1"
                or
                cluster_cfg.get("trend_cluster_source_diversity_mode") == "artifact_simpson_v1"
                or cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False)
            ):
                qdrant_retracted = await sync_retracted_trends(session, qdrant, workspace_id)
        except Exception as exc:
            # Логируем первопричину ДО попытки записи статуса: если запись сама
            # упадёт, исходное исключение иначе теряется безвозвратно.
            logger.exception(
                "run_semantic_clustering failed for workspace=%s run_id=%s",
                workspace_id,
                run_id,
            )
            await _mark_run_failed(session, run_id, workspace_id, exc)
            raise
        finally:
            await qdrant.close()
    return {
        "workspace_id": workspace_id,
        "run_id": run_id,
        "semantic_clusters": len(semantic),
        "trend_clusters": len(stable),
        "emerging_signals": len(emerging),
        "quality_metrics": quality,
        "qdrant_trend_clusters": qdrant_index,
        "qdrant_retracted_trends": qdrant_retracted,
        "semantic_results": [
            {
                "cluster_id": item["cluster_id"],
                "workspace_id": item["workspace_id"],
                "post_count": item["post_count"],
                "source_count": item["source_count"],
                "lifecycle_state": item["lifecycle_state"],
                "coherence_score": item["coherence_score"],
                "freshness_score": item["freshness_score"],
                "top_concepts": item["top_concepts"],
            }
            for item in semantic
        ],
        "trend_results": [
            {
                "trend_id": item["signal_id"],
                "workspace_id": item["workspace_id"],
                "doc_count": len(item["doc_ids"]),
                "signal_stage": item["signal_stage"],
                "signal_score": item["signal_score"],
                "burst_score": item["burst_score"],
                "coherence": item["coherence_score"],
                "novelty": item["novelty_score"],
                "velocity_score": item["velocity_score"],
                "acceleration_score": item["acceleration_score"],
                "change_point_strength": item["change_point_strength"],
            }
            for item in stable
        ],
        "emerging_results": [
            {
                "signal_id": item["signal_id"],
                "workspace_id": item["workspace_id"],
                "doc_count": len(item["doc_ids"]),
                "signal_stage": item["signal_stage"],
                "signal_score": item["signal_score"],
                "confidence": item["confidence"],
                "velocity_score": item["velocity_score"],
                "acceleration_score": item["acceleration_score"],
                "change_point_strength": item["change_point_strength"],
            }
            for item in emerging
        ],
    }


async def run_signal_analysis(workspace_id: str | None = None) -> dict[str, Any]:
    qdrant = QdrantFrontierClient()
    from shared.db import get_session_factory

    async with get_session_factory()() as session:
        cluster_cfg = await _cluster_settings(session, workspace_id)
        run_id = await _create_run(
            session, workspace_id, _thresholds_from_cfg(cluster_cfg), stage="signal-analysis"
        )
        await session.commit()
        missing_signals: list[dict[str, Any]] = []
        # Счётчики gap-анализа заполняются внутри run_missing_signals_analysis и
        # уезжают в cluster_runs.summary: прометеевские метрики не переживают
        # дочерний процесс задания (admin/backend/scheduler.py::_run_job_subprocess),
        # поэтому без них «ноль сигналов» неотличим от «генератор тем умер».
        missing_counters: dict[str, int] = {}
        qdrant_index = {"indexed": 0, "failed": 0, "skipped": 0}
        qdrant_retracted = 0
        try:
            semantic = await _load_semantic_state(session, workspace_id, cluster_cfg, qdrant)
            touched_semantic = {item["cluster_id"] for item in semantic}
            stable, emerging, summary, quality, touched_trends, touched_emerging = (
                await _run_signal_analysis_core(
                    session,
                    workspace_id=workspace_id,
                    run_id=run_id,
                    cluster_cfg=cluster_cfg,
                    semantic=semantic,
                )
            )
            try:
                missing_signals = await run_missing_signals_analysis(
                    session,
                    workspace_id=workspace_id,
                    semantic=semantic,
                    stable=stable,
                    emerging=emerging,
                    counters=missing_counters,
                )
            except Exception:
                logger.exception("Missing signals analysis failed for workspace=%s", workspace_id)
                missing_signals = []
            await _lifecycle_updates(
                session,
                workspace_id,
                touched_semantic,
                touched_trends,
                touched_emerging,
                cluster_cfg,
            )
            await _finish_run(
                session,
                run_id,
                "success",
                {
                    "semantic_clusters_loaded": len(semantic),
                    "missing_signals_created_or_updated": len(missing_signals),
                    # topics_generated / topics_dropped_by_stoplist /
                    # topics_dropped_by_results / topics_dropped_by_gap /
                    # searxng_errors / topics_kept — по этим числам видно, кто
                    # виноват в нуле, без чтения логов дочернего процесса.
                    **missing_counters,
                    **summary,
                },
                quality,
            )
            await session.commit()
            qdrant_index = await _index_trend_clusters_in_qdrant(
                qdrant, run_id=run_id, stable=stable
            )
            if workspace_id and (
                cluster_cfg.get("trend_cluster_subgroup_mode", "legacy") == "artifact_complete_link_v1"
                or
                cluster_cfg.get("trend_cluster_source_diversity_mode") == "artifact_simpson_v1"
                or cluster_cfg.get("trend_cluster_require_pairwise_cohesion", False)
            ):
                qdrant_retracted = await sync_retracted_trends(session, qdrant, workspace_id)
        except Exception as exc:
            # См. комментарий в run_semantic_clustering: первопричина логируется
            # до любой recovery-записи.
            logger.exception(
                "run_signal_analysis failed for workspace=%s run_id=%s",
                workspace_id,
                run_id,
            )
            await _mark_run_failed(session, run_id, workspace_id, exc)
            raise
        finally:
            await qdrant.close()
    return {
        "workspace_id": workspace_id,
        "run_id": run_id,
        "semantic_clusters": len(semantic),
        "trend_clusters": len(stable),
        "emerging_signals": len(emerging),
        "missing_signals": len(missing_signals),
        "qdrant_trend_clusters": qdrant_index,
        "qdrant_retracted_trends": qdrant_retracted,
        "quality_metrics": quality,
        "missing_signal_results": [
            {
                "id": item["id"],
                "topic": item["topic"],
                "gap_score": item["gap_score"],
                "frontier_frequency": item["frontier_frequency"],
                "searxng_frequency": item["searxng_frequency"],
            }
            for item in missing_signals
        ],
    }
