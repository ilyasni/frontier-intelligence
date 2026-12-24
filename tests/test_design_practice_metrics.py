"""Existing signal thresholds are reapplied to verified artifact evidence."""

from datetime import UTC, datetime, timedelta

from tests.test_design_subgroup_pipeline import cfg, post, run
from worker.services import semantic_clustering as sc
from worker.services.design_practice import VERSION


def _verdict(*doc_ids):
    return {"status": "verified", "evidence": [
        {"doc_id": doc_id, "originator": f"Organization {index}"}
        for index, doc_id in enumerate(doc_ids)
    ]}


def test_supported_subset_recomputes_score_series_evidence_and_identity():
    posts = [post("a", [1, 0], hours=200), post("b", [1, 0], hours=180),
             post("fresh", [1, 0], hours=1)]
    _, groups = run(posts, trend_cluster_max_gap_hours=240)
    original = next(item for item in groups if set(item["doc_ids"]) == {"a", "b", "fresh"})
    _, baseline = run(posts[:2], trend_cluster_max_gap_hours=240)
    subset = sc.revalidate_supported_practice(
        original, _verdict("a", "b"), posts, cfg(trend_cluster_max_gap_hours=240),
    )
    assert subset is not None
    assert subset["signal_key"] == original["signal_key"]
    assert subset["existing_id"] == original["existing_id"]
    assert set(subset["doc_ids"]) == {"a", "b"}
    assert {post.post_id for post in subset["series_posts"]} == {"a", "b"}
    assert {entry["post_id"] for entry in subset["evidence"]} <= {"a", "b"}
    assert subset["signal_score"] == baseline[0]["signal_score"]
    assert subset["velocity_score"] == baseline[0]["velocity_score"]
    assert subset["last_seen_at"] == baseline[0]["last_seen_at"]
    assert subset["explainability"]["pairwise_cohesion"]["passed"]


def test_full_text_evidence_selects_whole_artifact_with_earliest_timestamp():
    teaser = post("teaser", [1, 0], hours=72, source="origin",
                  url="https://example.com/one", content="Excerpt")
    full = post("full", [1, 0], hours=1, source="feed",
                url="https://example.com/one?utm_source=copy", content="Long full text " * 50)
    adopter = post("adopter", [1, 0], hours=48, source="other",
                   url="https://example.com/two")
    unrelated = post("unrelated", [1, 0], hours=2, source="third",
                     url="https://example.com/three")
    posts = [teaser, full, adopter, unrelated]
    _, groups = run(posts, trend_cluster_max_gap_hours=100)
    original = next(item for item in groups if set(item["doc_ids"]) == {"teaser", "full", "adopter", "unrelated"})
    subset = sc.revalidate_supported_practice(
        original, _verdict("full", "adopter"), posts, cfg(trend_cluster_max_gap_hours=100),
    )
    assert subset is not None
    assert set(subset["doc_ids"]) == {"teaser", "full", "adopter"}
    assert {post.post_id for post in subset["series_posts"]} == {"teaser", "adopter"}
    assert subset["last_seen_at"] == max(teaser.published_at, adopter.published_at)
    assert "unrelated" not in str(subset["evidence"])


def test_split_or_missing_verified_artifacts_fail_closed():
    posts = [post("a", [1, 0]), post("b", [0, 1])]
    item = {"workspace_id": "design", "doc_ids": ["a", "b"], "signal_key": "original",
            "existing_id": None, "semantic_cluster_ids": []}
    assert sc.revalidate_supported_practice(item, _verdict("a", "b"), posts, cfg()) is None
    assert sc.revalidate_supported_practice(item, _verdict("a", "unknown"), posts, cfg()) is None
    assert sc.revalidate_supported_practice(item, _verdict("a", "a"), posts, cfg()) is None


def test_old_supported_subset_returns_fading_for_gate_to_keep_weak():
    old = datetime.now(UTC) - timedelta(days=20)
    posts = [post("a", [1, 0]), post("b", [1, 0])]
    posts = [sc.replace(item, published_at=old) for item in posts]
    item = {"workspace_id": "design", "doc_ids": ["a", "b"], "signal_key": "original",
            "existing_id": None, "semantic_cluster_ids": []}
    subset = sc.revalidate_supported_practice(
        item, _verdict("a", "b"), posts,
        cfg(persist_weak_signals=False, weak_signal_min_score=1.0),
    )
    assert subset is not None
    assert subset["explainability"]["subgroup"]["proposed_stage"] == "fading"


def test_suppressed_weak_subset_still_returns_assessment():
    posts = [post("a", [1, 0]), post("b", [1, 0])]
    item = {"workspace_id": "design", "doc_ids": ["a", "b"], "signal_key": "original",
            "existing_id": None, "semantic_cluster_ids": []}
    subset = sc.revalidate_supported_practice(
        item, _verdict("a", "b"), posts,
        cfg(persist_weak_signals=False, weak_signal_min_score=1.0,
            trend_cluster_stable_threshold=1.0, trend_cluster_emerging_threshold=1.0),
    )
    assert subset is not None
    assert subset["explainability"]["subgroup"]["proposed_stage"] == "weak"


def test_verified_full_membership_alias_preserves_identity_on_six_to_seven_growth():
    posts = [post(str(index), [1, 0], hours=index) for index in range(1, 8)]
    _, first = run(posts[:6])
    original = first[0]
    prior = {
        "id": "prior-stable-id", "workspace_id": "design",
        "cluster_key": original["signal_key"], "doc_ids": ["1", "2"],
        "explainability": {"practice_change": {
            "status": "verified", "version": VERSION, "workspace_id": "design",
            "candidate_doc_ids": list(original["doc_ids"]),
        }},
    }
    _, next_signals = run(posts, existing_trends=[prior])
    assert len(next_signals) == 1
    assert next_signals[0]["existing_id"] == "prior-stable-id"
    assert next_signals[0]["signal_key"] == original["signal_key"]
    assert set(next_signals[0]["doc_ids"]) == {str(index) for index in range(1, 8)}
    assert prior["doc_ids"] == ["1", "2"]


def test_unverified_or_old_version_alias_is_never_used_for_identity():
    posts = [post(str(index), [1, 0], hours=index) for index in range(1, 8)]
    _, first = run(posts[:6])
    original = first[0]
    for status, version in (("rejected", VERSION), ("verified", "old-version")):
        prior = {
            "id": "prior-stable-id", "workspace_id": "design",
            "cluster_key": original["signal_key"], "doc_ids": ["1", "2"],
            "explainability": {"practice_change": {
                "status": status, "version": version, "workspace_id": "design",
                "candidate_doc_ids": list(original["doc_ids"]),
            }},
        }
        _, next_signals = run(posts, existing_trends=[prior])
        assert next_signals[0]["existing_id"] is None
