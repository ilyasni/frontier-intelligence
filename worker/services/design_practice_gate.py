"""Проверка изменения практики перед записью предложенных дизайн-трендов."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from typing import Any

from worker.services.design_practice import VERSION, evidence_digest, verify_practice
from worker.services.trend_artifacts import independent_artifact_groups

logger = logging.getLogger(__name__)
MODE = "grounded_change_v1"
_CACHE_TTL = timedelta(hours=6)


def candidate_documents(item: dict, posts: list[Any]) -> list[dict]:
    """Один самый полный текст на артефакт; дата остаётся первой датой артефакта."""
    wanted = set(item["doc_ids"])
    selected = [post for post in posts
                if post.post_id in wanted and post.workspace_id == item["workspace_id"]]
    if {post.post_id for post in selected} != wanted:
        raise ValueError("missing_documents")
    documents = []
    for group in independent_artifact_groups(selected):
        full = min(group, key=lambda p: (-len(p.content or ""), p.published_at, p.post_id))
        documents.append({
            "id": full.post_id, "title": full.title or "", "url": full.url or "",
            "published_at": min(p.published_at for p in group).isoformat(),
            "content": full.content or "",
        })
    return sorted(documents, key=lambda doc: doc["id"])


async def _route_fingerprint(client: Any) -> str:
    """Отпечаток действующей политики без credentials и без вызова модели."""
    from shared.llm_control_plane import task_family_for_task

    await client.refresh_runtime_overrides()
    candidates, mode, exception_only = client._policy_candidates(
        task="mcp_synthesis", task_family=task_family_for_task("mcp_synthesis"),
        provider_override=None, model_override=None,
    )
    payload = {
        "mode": mode, "exception_only": exception_only,
        "candidates": [{"provider": value.provider, "model": value.model}
                       for value in candidates],
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _cached(cache: list[dict], digest: str, route: str, now: datetime) -> dict | None:
    for item in cache:
        if not isinstance(item, dict) or (
            item.get("version") != VERSION
            or item.get("workspace_id") != "design"
            or item.get("input_digest") != digest
            or item.get("route_fingerprint") != route
            or item.get("status") not in {"verified", "rejected", "insufficient"}
            or "run_budget_exhausted" in (item.get("reasons") or [])
        ):
            continue
        try:
            checked = datetime.fromisoformat(item["checked_at"])
            age = now - checked
        except (KeyError, ValueError, TypeError):
            continue
        if timedelta(0) <= age < _CACHE_TTL:
            return {**item, "cache_hit": True}
    return None


async def evaluate_candidates(
    stable: list[dict], emerging: list[dict], *, posts: list[Any], cfg: dict,
    cache: list[dict], client_factory=None, route_fingerprint: str | None = None,
    verifier=None, revalidator=None, now: datetime | None = None,
) -> dict[str, int]:
    """Меняет stage только для прошедших прежние gates proposed stable/emerging."""
    summary = {
        "practice_checked": 0, "practice_verified": 0, "practice_rejected": 0,
        "practice_insufficient": 0, "practice_errors": 0,
        "practice_cache_hits": 0, "practice_deferred": 0,
    }
    if cfg.get("trend_cluster_practice_verification") != MODE:
        return summary
    now = now or datetime.now(UTC)
    candidates = sorted(
        [item for item in [*stable, *emerging]
         if item.get("workspace_id") == "design"
         and item.get("explainability", {}).get("subgroup", {}).get("proposed_stage")
         in {"stable", "emerging"}],
        key=lambda item: (-float(item.get("signal_score", 0)), item["signal_key"]),
    )
    if not candidates:
        return summary
    originals = {id(item): deepcopy(item) for item in candidates}
    if client_factory is None:
        from worker.llm_router_client import LLMRouterClient
        client_factory = lambda: LLMRouterClient(redis=None, service_name="worker")
    verifier = verifier or verify_practice
    limit = max(0, min(40, int(cfg.get("trend_cluster_practice_max_per_run", 20))))
    seconds = max(0.0, min(600.0, float(cfg.get("trend_cluster_practice_max_seconds", 240))))
    deadline = time.monotonic() + seconds
    client = None
    route = route_fingerprint
    fixed_route = route_fingerprint is not None
    calls = 0
    init_failed = False
    try:
        for item in candidates:
            # Ни любой exception, ни disabled auto_promote не могут сохранить
            # optimistic stage, полученный до вызова этого модуля.
            item["signal_stage"] = "weak"
            exp = item["explainability"]
            reasons = exp.setdefault("promotion_block_reasons", [])
            if "subgroup_trend_evidence_unverified" not in reasons:
                reasons.append("subgroup_trend_evidence_unverified")
            verdict = None
            digest = ""
            try:
                documents = candidate_documents(item, posts)
                digest = evidence_digest(documents, "design")
            except (ValueError, TypeError, AttributeError):
                documents = []
                verdict = {"status": "insufficient", "reasons": ["missing_documents"]}
            remaining = deadline - time.monotonic()
            if verdict is None and (limit == 0 or remaining <= 0):
                verdict = {"status": "insufficient", "reasons": ["run_budget_exhausted"]}
                summary["practice_deferred"] += 1
            if verdict is None and client is None and not init_failed:
                try:
                    client = client_factory()
                except Exception as exc:
                    logger.warning("Design practice route unavailable: %s", type(exc).__name__)
                    init_failed = True
            if verdict is None and client is not None and not fixed_route and not init_failed:
                try:
                    route = await asyncio.wait_for(
                        _route_fingerprint(client), timeout=max(0, deadline - time.monotonic()),
                    )
                except Exception as exc:
                    logger.warning("Design practice route refresh failed: %s", type(exc).__name__)
                    init_failed = True
            if verdict is None and init_failed:
                verdict = {"status": "error", "reasons": ["route_unavailable"]}
            if verdict is None:
                verdict = _cached(cache, digest, route or "", now)
                if verdict:
                    summary["practice_cache_hits"] += 1
            if verdict is None:
                remaining = deadline - time.monotonic()
                if calls >= limit or remaining <= 0:
                    verdict = {"status": "insufficient", "reasons": ["run_budget_exhausted"]}
                    summary["practice_deferred"] += 1
                else:
                    calls += 1
                    try:
                        verdict = await asyncio.wait_for(
                            verifier(documents, client, workspace_id="design", input_digest=digest),
                            timeout=remaining,
                        )
                        if not fixed_route:
                            after_route = await asyncio.wait_for(
                                _route_fingerprint(client),
                                timeout=max(0, deadline - time.monotonic()),
                            )
                            if after_route != route:
                                verdict = {"status": "error", "reasons": ["route_changed_during_check"]}
                    except Exception as exc:
                        logger.warning("Design practice check failed: %s", type(exc).__name__)
                        verdict = {"status": "error", "reasons": ["verification_failed"]}
                    if not isinstance(verdict, dict) or verdict.get("status") not in {
                        "verified", "rejected", "insufficient", "error",
                    }:
                        verdict = {"status": "error", "reasons": ["invalid_verdict"]}
            verdict = {
                **verdict, "version": VERSION, "workspace_id": "design",
                "input_digest": digest, "route_fingerprint": route or "",
                "checked_at": verdict.get("checked_at", now.isoformat()),
            }
            exp["practice_change"] = verdict
            summary["practice_checked"] += 1
            status = verdict["status"]
            summary[{"verified": "practice_verified", "rejected": "practice_rejected",
                     "insufficient": "practice_insufficient", "error": "practice_errors"}[status]] += 1
            if status == "verified" and cfg.get("trend_cluster_subgroup_auto_promote") is True:
                supported = None
                try:
                    if revalidator is not None:
                        supported = revalidator(item, verdict, posts, cfg)
                except Exception as exc:
                    logger.warning("Design practice metric check failed: %s", type(exc).__name__)
                supported_stage = (
                    supported.get("explainability", {}).get("subgroup", {}).get("proposed_stage")
                    if isinstance(supported, dict) else None
                )
                verdict["support_assessment"] = {
                    "proposed_stage": supported_stage,
                    **({key: supported.get(key) for key in (
                        "doc_ids", "signal_score", "source_count", "velocity_score",
                        "acceleration_score", "has_recent_change_point",
                    )} if isinstance(supported, dict) else {}),
                }
                if supported_stage not in {"stable", "emerging"}:
                    reasons.append("practice_support_thresholds_not_met")
                    continue
                original_stage = exp["subgroup"]["proposed_stage"]
                original_title = item.get("title")
                verdict["candidate_doc_ids"] = list(item["doc_ids"])
                identity = {key: item.get(key) for key in (
                    "signal_key", "existing_id", "workspace_id", "semantic_cluster_ids",
                ) if key in item}
                item.update(supported)
                item.update(identity)
                exp = item["explainability"]
                exp["practice_change"] = verdict
                item["signal_stage"] = (
                    "stable" if original_stage == supported_stage == "stable" else "emerging"
                )
                # Проверено именно синтезированное утверждение. Заголовок одного
                # исходного материала может обещать больше и не должен наследоваться.
                verdict["candidate_title"] = original_title
                item["title"] = verdict["claim"]["after"]
                item["title_ru"] = None
                item["insight"] = (
                    f"Подтверждённое изменение: {verdict['claim']['before']} → "
                    f"{verdict['claim']['after']}"
                )
                item["opportunity"] = ""
                exp["promotion_block_reasons"] = [
                    reason for reason in exp.get("promotion_block_reasons", [])
                    if reason != "subgroup_trend_evidence_unverified"
                ]
                item["recommended_watch_action"] = (
                    "Проверять новые независимые внедрения и динамику подтверждённой практики."
                )
            elif status != "verified":
                reasons.append("practice_change_" + status)
        # Пересекающиеся тематические группы могут сузиться до одних свидетельств.
        # Один набор внедрений публикуем один раз; проигравший остаётся кандидатом
        # исходной широкой темы, сохраняя её identity и пригодный verifier cache.
        seen_support: set[tuple[str, tuple[str, ...]]] = set()
        promoted_candidates = sorted(
            [item for item in candidates if item["signal_stage"] in {"stable", "emerging"}],
            key=lambda item: (
                not bool(item.get("existing_id")), item["signal_stage"] != "stable",
                -float(item.get("signal_score", 0)), item["signal_key"],
            ),
        )
        for item in promoted_candidates:
            signature = (item["workspace_id"], tuple(sorted(item["doc_ids"])))
            if signature not in seen_support:
                seen_support.add(signature)
                continue
            verdict = item["explainability"]["practice_change"]
            item.clear()
            item.update(originals[id(item)])
            item["signal_stage"] = "weak"
            item["explainability"]["practice_change"] = verdict
            reasons = item["explainability"].setdefault("promotion_block_reasons", [])
            reasons.append("duplicate_verified_practice")
        promoted = [item for item in emerging if item["signal_stage"] == "stable"]
        demoted = [item for item in stable if item["signal_stage"] != "stable"]
        stable[:] = [item for item in stable if item["signal_stage"] == "stable"] + promoted
        emerging[:] = [item for item in emerging if item["signal_stage"] != "stable"] + demoted
    finally:
        if client is not None:
            try:
                await client.close()
            except Exception as exc:
                logger.warning("Design practice client close failed: %s", type(exc).__name__)
    return summary
