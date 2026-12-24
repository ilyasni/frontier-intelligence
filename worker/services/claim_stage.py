"""Shadow projection: one vote per verified originator, never per delivery feed.

Projected records are numeric units, not publications. They must never be persisted
as posts or exposed as evidence URLs. Original document IDs remain in the result.
"""
from dataclasses import replace
from datetime import datetime, timezone, timedelta
import hashlib

from worker.services import semantic_clustering as sc
from worker.services.design_practice import _originator_id


def assess_claim(claim, posts, cfg, *, workspace_id):
    def blocked(reason):
        return {"stage": "weak", "reason": reason}

    if claim.get("status") != "verified":
        return blocked("claim_unverified")
    research_groups={}
    if claim.get("kind") == "research":
        identity=claim.get('research_independence',{})
        if identity.get('status')!='independent' or identity.get('independent_group_count',0)<2:
            return blocked('research_independence_unverified')
        research_groups={work:group[0] for group in identity['independent_groups'] for work in group}
    if claim.get("kind") not in {"practice", "product", "research"}:
        return blocked("unsupported_evidence_kind")
    by_id = {p.post_id: p for p in posts if p.workspace_id == workspace_id}
    units = {}
    documents = set()
    research_dates = {}
    for evidence in claim.get("evidence", []):
        if evidence.get("date_status") == "unverified":
            return blocked("event_date_requires_review")
        if research_groups and (not evidence.get('event_date') or evidence.get('date_status')!='metadata'):
            return blocked('research_original_date_missing')
        doc_id = evidence.get("doc_id")
        origin = (research_groups.get(evidence.get('originator')) if research_groups
                  else _originator_id(evidence.get("originator", "")))
        if doc_id not in by_id or not origin:
            return blocked("missing_evidence")
        post = by_id[doc_id]
        if evidence.get("event_date"):
            try:
                event_at = datetime.fromisoformat(evidence["event_date"]).replace(tzinfo=timezone.utc)
            except (TypeError, ValueError):
                return blocked("invalid_event_date")
            if event_at > post.published_at:
                return blocked("future_event_not_adoption")
            post = replace(post, published_at=event_at)
        if research_groups:
            work=evidence['originator']
            # Одна исходная дата на работу; версия/перепечатка её не обновляет.
            if work not in research_dates or post.published_at < research_dates[work][1]:
                research_dates[work]=(origin,post.published_at)
        documents.add(doc_id)
        # Latest repost must not make an old adoption appear new.
        if origin not in units or post.published_at < units[origin][0].published_at:
            units[origin] = (post, evidence)
    if len(units) < 2:
        return blocked("independent_teams_missing")
    if research_groups:
        if claim.get('research_scope_check',{}).get('status')!='confirmed':
            return blocked('research_scope_not_confirmed')
        now=sc.datetime.now(timezone.utc)
        cutoff=now-timedelta(days=90)
        latest_by_group={}
        for group, published in research_dates.values():
            if published > now:
                return blocked('future_research_publication')
            latest_by_group[group]=max(published,latest_by_group.get(group,published))
        dates=list(latest_by_group.values())
        recent=sum(d>=cutoff for d in dates)
        stage='fading' if max(dates)<cutoff else 'stable' if recent>=2 else 'weak'
        return {'stage':stage,'reason':'research_independent_work_lifecycle',
            'evidence_kind':'research','stage_scope':'research_direction',
            'lifecycle_window_days':90,'recent_independent_groups':recent,
            'originator_count':len(units),'document_ids':sorted(documents),
            'last_independent_work_at':max(dates).isoformat(),
            'temporal_basis':'latest_new_work_original_date_per_independent_author_group',
            'unit':'verified_independent_research_group'}
    projected = []
    for origin, (post, evidence) in sorted(units.items()):
        identity = hashlib.sha256(f"{workspace_id}|{claim['id']}|{origin}".encode()).hexdigest()
        projected.append(replace(
            post, post_id=f"claim-unit:{identity}", source_id=origin,
            title=f"{origin}: {claim['after']}",
            content=f"{origin}: {evidence['change_quote']}",
            url=f"https://claim-units.invalid/{identity}",
            tags=sc._terms(claim["after"])[:8],
        ))
    config = {**cfg, "persist_weak_signals": True,
              "trend_cluster_subgroup_mode": "artifact_complete_link_v1",
              "trend_cluster_source_diversity_mode": "artifact_simpson_v1"}
    semantics = sc._semantic_results(projected, [[p] for p in projected], [])
    for row in semantics:
        row["cluster_id"] = row["cluster_key"]
    stable, emerging = sc._signal_results(semantics, [], [], config)
    results = [*stable, *emerging]
    if len(results) != 1 or set(results[0]["doc_ids"]) != {p.post_id for p in projected}:
        return blocked("support_cohesion_or_gap_failed")
    result = results[0]
    return {
        "stage": result["explainability"]["subgroup"]["proposed_stage"],
        "reason": "existing_thresholds_on_verified_originator_units",
        "evidence_kind": claim["kind"],
        "stage_scope": "research_direction" if research_groups else "product_change" if claim['kind']=='product' else "adoption",
        "signal_score": result["signal_score"], "originator_count": len(units),
        "document_ids": sorted(documents), "unit": "verified_originator_per_claim",
        "temporal_basis": "explicit_event_date_else_earliest_supporting_publication",
        "velocity_score": result["velocity_score"],
        "acceleration_score": result["acceleration_score"],
        "source_diversity": result["explainability"]["source_diversity"],
        "pairwise_cohesion": result["explainability"]["pairwise_cohesion"],
    }
