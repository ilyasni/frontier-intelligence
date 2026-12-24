"""Инварианты баланса источников и защиты promotion от цепочек похожести."""

from datetime import UTC, datetime, timedelta
import json
import math
from pathlib import Path

import pytest

from worker.services import semantic_clustering as c

_FIXTURES = Path(__file__).parent / "fixtures"
_LIVE_CASES = json.loads((_FIXTURES / "design_diversity_evidence_20261020.json").read_text())["cases"]
_LABELS = {
    row["case_id"]: row for row in json.loads(
        (_FIXTURES / "design_diversity_labels_20261020.json").read_text()
    )["cases"]
}


def _cfg(**overrides):
    return {
        "trend_cluster_similarity_threshold": 0.85,
        "trend_cluster_max_gap_hours": 504,
        "trend_cluster_min_semantic_clusters": 2,
        "trend_cluster_min_docs": 3,
        "trend_cluster_stable_threshold": 0.2,
        "trend_cluster_emerging_threshold": 0.2,
        "trend_cluster_min_source_diversity": 0.28,
        "trend_cluster_source_diversity_mode": "artifact_simpson_v1",
        "trend_cluster_require_pairwise_cohesion": True,
        "cluster_min_evidence_count": 2,
        "signal_short_window_hours": 24,
        "signal_baseline_window_days": 14,
        "signal_velocity_weight": 0.14,
        "signal_acceleration_weight": 0.1,
        "change_point_min_size": 2,
        "change_point_recent_hours": 48,
        "signal_min_source_count": 2,
        "persist_weak_signals": True,
        **overrides,
    }


def _posts(counts):
    now = datetime.now(UTC)
    return [
        c.ClusterPost(
            post_id=f"{source}-{i}", workspace_id="design", source_id=source,
            content=f"Самостоятельный кейс {source} {i}",
            published_at=now-timedelta(hours=i),
            relevance_score=0.9, source_score=0.8, tags=["design"],
            title=f"Самостоятельный кейс {source} {i}",
            url=f"https://{source}.example/case/{i}", vector=[1.0, 0.0],
        )
        for source, count in counts.items() for i in range(count)
    ]


def _run(posts, partitions=None, existing_trends=None, rejected=None, **overrides):
    partitions = partitions or [[post] for post in posts]
    semantic = c._semantic_results(posts, partitions, [])
    for index, item in enumerate(semantic):
        item["cluster_id"] = f"semantic:test-{index}"
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    series = {
        item["cluster_id"]: [
            {"window_start":now-timedelta(hours=48), "window_end":now-timedelta(hours=24),
             "doc_count":1, "source_count":1, "avg_relevance":0.9,
             "avg_source_score":0.8, "freshness_score":0.9},
            {"window_start":now-timedelta(hours=24), "window_end":now,
             "doc_count":4, "source_count":2, "avg_relevance":0.9,
             "avg_source_score":0.8, "freshness_score":1.0},
        ] for item in semantic
    }
    extra = {"rejected_trends_out": rejected} if rejected is not None else {}
    stable, other = c._signal_results(semantic, existing_trends or [], [], _cfg(**overrides),
                                      signal_series_by_id=series, **extra)
    assert len(stable)+len(other) == 1
    return (stable+other)[0]


def test_diversity_is_invariant_to_semantic_partition():
    posts = _posts({"a":4, "b":4, "c":4, "d":4})
    split = _run(posts)
    merged = _run(posts, [posts[:8], posts[8:]])
    assert split["source_diversity_score"] == merged["source_diversity_score"] == 0.75
    assert split["signal_stage"] == merged["signal_stage"] == "stable"


def test_proportional_growth_preserves_balance():
    small = _run(_posts({"a":2, "b":2, "c":2, "d":2}))
    large = _run(_posts({"a":4, "b":4, "c":4, "d":4}))
    assert small["source_diversity_score"] == large["source_diversity_score"] == 0.75


def test_adding_a_new_source_does_not_lose_corroboration():
    before = _run(_posts({"a":4, "b":4, "c":3, "d":3}))
    after = _run(_posts({"a":4, "b":4, "c":3, "d":3, "e":4}))
    assert after["source_diversity_score"] > before["source_diversity_score"]
    assert after["signal_stage"] == before["signal_stage"] == "stable"


@pytest.mark.parametrize("mode", ["url", "headline"])
def test_syndicated_artifact_is_not_two_independent_feeds(mode):
    posts = _posts({"a":1,"b":1})
    if mode == "url":
        posts[1].url = posts[0].url + "?utm_source=mirror"
    else:
        posts[1].title = posts[0].title
    result = _run(posts)
    assert result["source_diversity_score"] == 0.0
    assert result["signal_stage"] not in {"stable", "emerging"}


def test_duplicate_membership_does_not_change_artifact_distribution():
    posts = _posts({"a":2,"b":1,"c":1})
    single = _run(posts)
    overlapping = _run(posts, [[posts[0],posts[1]], [posts[0],posts[2]], [posts[3]]])
    assert single["source_diversity_score"] == overlapping["source_diversity_score"] == 0.625


def test_dominance_can_legitimately_reduce_diversity():
    balanced = _run(_posts({"a":2,"b":2}))
    dominant = _run(_posts({"a":20,"b":2}))
    assert dominant["source_diversity_score"] < balanced["source_diversity_score"]
    assert dominant["signal_stage"] not in {"stable", "emerging"}


def test_identical_headline_outside_echo_gap_is_separate_artifact():
    posts = _posts({"a":1,"b":1})
    posts[1].title = posts[0].title
    posts[1].published_at -= timedelta(hours=73)
    assert _run(posts)["source_diversity_score"] == 0.5


def test_missing_artifact_keys_do_not_collapse_unrelated_posts():
    posts = _posts({"a":1,"b":1})
    for post in posts:
        post.url = ""
        post.title = ""
    assert _run(posts)["source_diversity_score"] == 0.5


def test_connected_similarity_chain_cannot_be_promoted():
    posts = _posts({"a":1,"b":1,"c":1})
    for p, angle in zip(posts, [0, 25, 50]):
        p.vector = [math.cos(math.radians(angle)), math.sin(math.radians(angle))]
    guarded = _run(posts)
    assert guarded["signal_stage"] not in {"stable", "emerging"}
    assert guarded["explainability"]["pairwise_cohesion"]["passed"] is False
    assert _run(posts, trend_cluster_require_pairwise_cohesion=False)["signal_stage"] == "stable"


def test_temporal_chain_cannot_evade_maximum_group_span():
    posts = _posts({"a":1,"b":1,"c":1})
    for p, hours in zip(posts, [0,400,800]):
        p.published_at = datetime.now(UTC)-timedelta(hours=hours)
    assert _run(posts)["signal_stage"] not in {"stable","emerging"}


def test_pairwise_threshold_includes_exact_boundary():
    result = _run(_posts({"a":1,"b":1,"c":1}),
                  trend_cluster_similarity_threshold=1.0)
    assert result["signal_stage"] == "stable"


def test_legacy_mode_remains_unchanged_for_other_workspaces():
    result = _run(_posts({"a":4,"b":4,"c":4,"d":4}),
                  trend_cluster_source_diversity_mode="legacy",
                  trend_cluster_require_pairwise_cohesion=False)
    assert result["source_diversity_score"] == 0.25
    assert result["signal_stage"] not in {"stable","emerging"}


def test_unknown_metric_version_is_not_silently_used():
    with pytest.raises(ValueError, match="diversity"):
        _run(_posts({"a":1,"b":1}), trend_cluster_source_diversity_mode="typo")


def test_existing_stable_is_flagged_for_retraction_on_cohesion_failure():
    posts = _posts({"a":1,"b":1,"c":1})
    for p, angle in zip(posts, [0,25,50]):
        p.vector = [math.cos(math.radians(angle)), math.sin(math.radians(angle))]
    existing = [{"id":"prior-stable","workspace_id":"design","cluster_key":"prior-key",
                 "doc_ids":[p.post_id for p in posts]}]
    rejected = []
    _run(posts, existing_trends=existing, rejected=rejected)
    assert len(rejected) == 1
    assert rejected[0]["id"] == "prior-stable"
    assert rejected[0]["reason"] == "pairwise_cohesion"


def test_existing_echo_stable_is_flagged_even_when_weak_is_suppressed():
    posts = _posts({"a":1,"b":1})
    posts[1].url = posts[0].url
    semantic = c._semantic_results(posts, [[p] for p in posts], [])
    for index,item in enumerate(semantic):
        item["cluster_id"] = f"s{index}"
    rejected = []
    stable,other = c._signal_results(
        semantic, [{"id":"echo-stable","workspace_id":"design","cluster_key":"echo-key",
                    "doc_ids":[p.post_id for p in posts]}], [],
        _cfg(persist_weak_signals=False), rejected_trends_out=rejected)
    assert not stable
    assert rejected and rejected[0]["id"] == "echo-stable"
    assert "source_diversity" in rejected[0]["reason"]


def test_merged_rejected_group_retracts_all_overlapping_stables_in_workspace():
    posts = _posts({"a":1,"b":1,"c":1})
    for p, angle in zip(posts, [0,25,50]):
        p.vector = [math.cos(math.radians(angle)), math.sin(math.radians(angle))]
    existing = [
        {"id":"prior-a","workspace_id":"design","cluster_key":"key-a",
         "doc_ids":[posts[0].post_id]},
        {"id":"prior-b","workspace_id":"design","cluster_key":"key-b",
         "doc_ids":[posts[-1].post_id]},
        {"id":"foreign","workspace_id":"disruption","cluster_key":"key-c",
         "doc_ids":[posts[0].post_id]},
    ]
    rejected = []
    _run(posts, existing_trends=existing, rejected=rejected)
    assert {item["id"] for item in rejected} == {"prior-a","prior-b"}


@pytest.mark.parametrize("size", [65, 1100])
def test_pairwise_numpy_matches_scalar_across_blocks(monkeypatch,size):
    if c.np is None:
        pytest.skip("NumPy не установлен")
    posts = _posts({f"s{i}":1 for i in range(size)})
    expected = c._pairwise_cohesion(posts, 0.85, 504)
    with monkeypatch.context() as patch:
        patch.setattr(c,"np",None)
        assert c._pairwise_cohesion(posts,0.85,504)==expected
    posts[-1].vector = [0.5,math.sqrt(0.75)]
    actual = c._pairwise_cohesion(posts,0.85,504)
    with monkeypatch.context() as patch:
        patch.setattr(c,"np",None)
        assert c._pairwise_cohesion(posts,0.85,504)==actual
    assert actual["passed"] is False


def test_pairwise_numpy_boundary_and_permutation(monkeypatch):
    if c.np is None:
        pytest.skip("NumPy не установлен")
    posts = _posts({f"s{i}":1 for i in range(65)})
    posts[-1].vector = [0.85,math.sqrt(1-0.85**2)]
    actual = c._pairwise_cohesion(posts,0.85,504)
    with monkeypatch.context() as patch:
        patch.setattr(c,"np",None)
        assert c._pairwise_cohesion(posts,0.85,504)==actual
    assert c._pairwise_cohesion(list(reversed(posts)),0.85,504)==actual


@pytest.mark.parametrize("case", _LIVE_CASES, ids=lambda case: case["case_id"])
def test_frozen_live_source_balance_labels(case):
    from shared.provenance import ProvenancePost
    from worker.services.source_diversity import artifact_source_balance

    posts = [ProvenancePost(
        post_id=p["post_id"], source_id=p["source_id"], url=p["url"],
        title=p["title_key"], published_at=datetime.fromisoformat(p["published_at"]),
    ) for p in case["posts"]]
    score, details = artifact_source_balance(posts)
    expected = _LABELS[case["case_id"]]["source_balance"] == "pass"
    assert (score >= 0.28) == expected
    assert details["raw_post_count"] == len({post.post_id for post in posts})
