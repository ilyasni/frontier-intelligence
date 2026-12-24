"""Behavioral tests for deterministic complete-link trend subgroup splitting."""
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import math

import pytest

from worker.services import trend_subgroups as splitter
from worker.services.clustering_math import cosine


@dataclass
class Post:
    post_id: str
    vector: list[float]
    published_at: datetime
    workspace_id: str = "design"


BASE = datetime(2026, 10, 20, tzinfo=UTC)


def post(post_id: str, vector: list[float], hours: float = 0) -> Post:
    return Post(post_id, vector, BASE + timedelta(hours=hours))


def ids(groups: list[list[Post]]) -> list[list[str]]:
    return [[p.post_id for p in group] for group in groups]


def test_bridge_edge_cannot_join_two_coherent_topics() -> None:
    # a-b and b-c pass at 0.7; a-c is orthogonal.
    group = [post("a", [1, 0]), post("b", [1, 1]), post("c", [0, 1])]
    result, diag = splitter.split_complete_link(group, 0.7, 24)
    assert ids(result) == [["a", "b"], ["c"]]
    assert diag == {
        "algorithm": "complete_link_v1", "parent_size": 3,
        "subgroup_count": 2, "split": True, "limit_exceeded": False,
    }


def test_empty_singleton_and_coherent_group_retained() -> None:
    assert ids(splitter.split_complete_link([], 0.8, 24)[0]) == []
    one = post("a", [1, 0])
    assert splitter.split_complete_link([one], 0.8, 24)[0] == [[one]]
    coherent = [post("b", [1, 0], 1), one]
    groups, diag = splitter.split_complete_link(coherent, 0.8, 24)
    assert ids(groups) == [["a", "b"]]
    assert diag["split"] is False


def test_exact_cosine_boundary_is_inclusive_and_above_boundary_splits() -> None:
    a = post("a", [1, 2, 3, 4])
    b = post("b", [4, 3, 2, 1])
    threshold = cosine(a.vector, b.vector)
    assert ids(splitter.split_complete_link([a, b], threshold, 24)[0]) == [["a", "b"]]
    assert ids(splitter.split_complete_link([a, b], threshold + 1e-12, 24)[0]) == [["a"], ["b"]]
    assert ids(splitter.split_complete_link([a, b], threshold - 1e-12, 24)[0]) == [["a", "b"]]


def test_full_time_span_is_checked_on_each_merge() -> None:
    group = [post("a", [1, 0], 0), post("b", [1, 0], 20), post("c", [1, 0], 40)]
    assert ids(splitter.split_complete_link(group, 0.8, 24)[0]) == [["a", "b"], ["c"]]
    assert ids(splitter.split_complete_link(group[:2], 0.8, 20)[0]) == [["a", "b"]]


@pytest.mark.parametrize("order", [(0, 1, 2, 3), (3, 2, 1, 0), (2, 0, 3, 1)])
def test_input_permutation_and_similarity_ties_are_deterministic(order: tuple[int, ...]) -> None:
    group = [post(key, [1, 0]) for key in "abcd"]
    # Time constraint forces ties to resolve consistently: a-b and c-d are eligible.
    group[2].published_at += timedelta(hours=40)
    group[3].published_at += timedelta(hours=40)
    result, _ = splitter.split_complete_link([group[i] for i in order], 0.8, 24)
    assert ids(result) == [["a", "b"], ["c", "d"]]


def test_merged_group_wins_equal_score_tie_by_smallest_post_id() -> None:
    # a-b merge first (cosine 1); then {a,b}-c and c-d both score 0.8.
    # The merged group's smallest ID a wins the tie, while a-d is below 0.8.
    group = [post("d", [7, 24]), post("c", [4, 3]),
             post("b", [1, 0]), post("a", [1, 0])]
    result, _ = splitter.split_complete_link(group, 0.8, 24)
    assert ids(result) == [["a", "b", "c"], ["d"]]


def test_invalid_vectors_do_not_create_false_similarity_edges() -> None:
    group = [post("a", [0, 0]), post("b", [0, 0]), post("c", [float("nan"), 1])]
    assert ids(splitter.split_complete_link(group, 0.0, 24)[0]) == [["a"], ["b"], ["c"]]


def test_rejects_duplicate_ids_and_mixed_workspaces() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        splitter.split_complete_link([post("a", [1]), post("a", [1])], 0.8, 24)
    other = post("b", [1])
    other.workspace_id = "auto_hmi"
    with pytest.raises(ValueError, match="workspace"):
        splitter.split_complete_link([post("a", [1]), other], 0.8, 24)


def test_size_limit_returns_original_group_with_diagnostic() -> None:
    group = [post("b", [1]), post("a", [0])]
    result, diag = splitter.split_complete_link(group, 0.8, 24, max_component_size=1)
    assert result == [group]
    assert diag["limit_exceeded"] is True
    assert diag["parent_size"] == 2
    assert diag["split"] is False


@pytest.mark.skipif(splitter.np is None, reason="NumPy unavailable")
def test_numpy_and_scalar_paths_match_at_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    a = post("a", [1, 2, 3, 4])
    b = post("b", [4, 3, 2, 1])
    c = post("c", [1, 2, 3, 4])
    threshold = cosine(a.vector, b.vector)
    numpy_results = [ids(splitter.split_complete_link([c, b, a], t, 24)[0])
                     for t in (threshold - 1e-12, threshold, threshold + 1e-12)]
    monkeypatch.setattr(splitter, "np", None)
    scalar_results = [ids(splitter.split_complete_link([c, b, a], t, 24)[0])
                      for t in (threshold - 1e-12, threshold, threshold + 1e-12)]
    assert numpy_results == scalar_results


@pytest.mark.skipif(splitter.np is None, reason="NumPy unavailable")
@pytest.mark.parametrize("seed", range(8))
def test_numpy_and_scalar_paths_match_for_similar_vectors_with_ties(
    monkeypatch: pytest.MonkeyPatch, seed: int,
) -> None:
    rng = random.Random(seed)
    group = []
    for i in range(30):
        center = i % 3
        vector = [1.0 if dimension == center else 0.0 for dimension in range(12)]
        vector = [value + rng.gauss(0, 0.06) for value in vector]
        if i % 5 == 4:
            vector = list(group[-1].vector)  # exact cosine tie
        group.append(post(f"p{i:02d}", vector))
    numpy_result = ids(splitter.split_complete_link(group, 0.97, 24)[0])
    monkeypatch.setattr(splitter, "np", None)
    scalar_result = ids(splitter.split_complete_link(group, 0.97, 24)[0])
    assert numpy_result == scalar_result


def test_overlapping_maximal_cliques_preserve_both_coherent_topics() -> None:
    def angled(degrees: int) -> list[float]:
        radians = math.radians(degrees)
        return [math.cos(radians), math.sin(radians)]

    group = [post("a", angled(-20)), post("b", angled(0)),
             post("c", angled(10)), post("d", angled(35))]
    expected = [["a", "b", "c"], ["c", "d"]]
    for input_group in (group, list(reversed(group))):
        candidates, diag = splitter.coherent_candidates(input_group, 0.85, 24)
        assert ids(candidates) == expected
        assert diag["algorithm"] == "bounded_cliques_v1"
        assert diag["truncated"] is False


@pytest.mark.parametrize("caps", [{"max_states": 1}, {"max_cliques": 1}])
def test_clique_budget_fallback_keeps_every_item_in_coherent_group(caps: dict) -> None:
    group = [post("a", [1, 0]), post("b", [1, 0]),
             post("c", [0, 1]), post("d", [0, 1])]
    candidates, diag = splitter.coherent_candidates(group, 0.85, 24, **caps)
    assert diag["truncated"] is True
    assert diag["enumerated_cliques"] <= caps.get("max_cliques", 256)
    assert diag["fallback_groups"] >= 1
    assert {item.post_id for candidate in candidates for item in candidate} == {"a", "b", "c", "d"}
    assert all(all(cosine(left.vector, right.vector) >= 0.85
                   for i, left in enumerate(candidate) for right in candidate[i + 1:])
               for candidate in candidates)


def test_capped_enumeration_recovers_later_overlapping_clique_for_every_input_order() -> None:
    def angled(degrees: int) -> list[float]:
        radians = math.radians(degrees)
        return [math.cos(radians), math.sin(radians), 0.0]

    early = [post(f"a{i}", [0.0, 0.0, 1.0]) for i in range(5)]
    topic = [post("m0", angled(-20)), post("m1", angled(0)),
             post("m2", angled(10)), post("m3", angled(35))]
    for source in (early + topic, list(reversed(early + topic))):
        candidates, diag = splitter.coherent_candidates(
            source, 0.85, 24, max_cliques=1
        )
        assert ["m0", "m1", "m2"] in ids(candidates)
        assert ["m2", "m3"] in ids(candidates)
        assert diag["truncated"] is True
        assert diag["fallback_groups"] == len(source)


def test_near_complete_1024_graph_does_not_recurse() -> None:
    center = [1.0, 0.0]
    left = [math.cos(math.radians(-20)), math.sin(math.radians(-20))]
    right = [math.cos(math.radians(20)), math.sin(math.radians(20))]
    group = [post(f"p{i:04d}", center) for i in range(1022)]
    group.extend([post("left", left), post("right", right)])
    candidates, diag = splitter.coherent_candidates(group, 0.85, 24)
    assert len(candidates) == 2
    assert sorted(len(candidate) for candidate in candidates) == [1023, 1023]
    assert diag["truncated"] is False


def test_clique_rejects_mixed_workspace_and_duplicates() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        splitter.coherent_candidates([post("a", [1]), post("a", [1])], 0.85, 24)
    other = post("b", [1])
    other.workspace_id = "other"
    with pytest.raises(ValueError, match="workspace"):
        splitter.coherent_candidates([post("a", [1]), other], 0.85, 24)


def test_cliques_respect_full_time_span_and_oversize_fallback() -> None:
    group = [post("a", [1, 0], 0), post("b", [1, 0], 20),
             post("c", [1, 0], 40)]
    candidates, diag = splitter.coherent_candidates(group, 0.85, 24)
    assert ids(candidates) == [["a", "b"], ["b", "c"]]
    assert diag["truncated"] is False
    oversized, diagnostic = splitter.coherent_candidates(
        group, 0.85, 24, max_component_size=2
    )
    assert ids(oversized) == [["a"], ["b"], ["c"]]
    assert diagnostic["limit_exceeded"] is True
    assert diagnostic["truncated"] is True
