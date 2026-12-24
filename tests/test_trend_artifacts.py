"""Exact artifact units used by the opt-in subgroup pipeline."""
from datetime import UTC, datetime, timedelta

import pytest

from worker.services.semantic_clustering import ClusterPost
from worker.services.trend_artifacts import independent_artifact_groups


BASE = datetime(2026, 10, 15, tzinfo=UTC)
TITLE = "How emerging interface patterns change the future of automotive design"
BODY = " ".join(f"word{i}" for i in range(220))


def post(post_id: str, *, hours: int = 0, url: str = "", title: str = "",
         content: str = "", workspace: str = "design") -> ClusterPost:
    return ClusterPost(post_id=post_id, workspace_id=workspace, source_id="source",
                       content=content, published_at=BASE + timedelta(hours=hours),
                       relevance_score=0.5, source_score=0.5, tags=[], title=title,
                       url=url, vector=[1.0, 0.0])


def ids(groups: list[list[ClusterPost]]) -> list[list[str]]:
    return [[item.post_id for item in group] for group in groups]


def test_canonical_url_groups_across_any_window_and_keeps_singletons() -> None:
    group = [post("later", hours=120, url="https://m.example.com/story/amp?utm_source=rss"),
             post("single", url="https://example.com/other"),
             post("early", url="https://example.com/story")]
    assert ids(independent_artifact_groups(group)) == [["early", "later"], ["single"]]


def test_same_normalized_headline_within_72_hours_groups() -> None:
    group = [post("a", title="A New Design Trend!"),
             post("b", hours=72, title="a new design trend")]
    assert ids(independent_artifact_groups(group)) == [["a", "b"]]


def test_four_day_long_exact_text_echo_groups_despite_window() -> None:
    group = [post("pliner", title=TITLE, content=BODY),
             post("habr", hours=96, title=TITLE.upper() + "!", content=BODY.upper() + ".")]
    assert ids(independent_artifact_groups(group)) == [["pliner", "habr"]]


def test_four_day_same_title_but_distinct_body_does_not_group() -> None:
    other = " ".join(f"different{i}" for i in range(220))
    group = [post("a", title=TITLE, content=BODY),
             post("b", hours=96, title=TITLE, content=other)]
    assert ids(independent_artifact_groups(group)) == [["a"], ["b"]]


def test_shared_long_intro_with_different_endings_is_not_an_exact_copy() -> None:
    group = [post("a", title=TITLE, content=BODY + " first independent conclusion"),
             post("b", hours=96, title=TITLE, content=BODY + " second distinct conclusion")]
    assert ids(independent_artifact_groups(group)) == [["a"], ["b"]]


@pytest.mark.parametrize("marker", ["Читать далее", "Read more…", "Continue reading"])
def test_explicit_truncated_rss_body_matches_full_article(marker: str) -> None:
    excerpt = " ".join(BODY.split()[:150])
    group = [post("full", title=TITLE, content=BODY),
             post("rss", hours=96, title=TITLE, content=excerpt + " " + marker)]
    assert ids(independent_artifact_groups(group)) == [["full", "rss"]]


def test_unmarked_shorter_body_does_not_match_by_prefix() -> None:
    group = [post("full", title=TITLE, content=BODY),
             post("short", hours=96, title=TITLE, content=" ".join(BODY.split()[:150]))]
    assert ids(independent_artifact_groups(group)) == [["full"], ["short"]]


def test_truncated_short_boilerplate_is_not_an_artifact() -> None:
    group = [post("full", title=TITLE, content=BODY),
             post("short", hours=96, title=TITLE,
                  content=" ".join(BODY.split()[:30]) + " Читать далее")]
    assert ids(independent_artifact_groups(group)) == [["full"], ["short"]]


def test_ambiguous_excerpt_cannot_bridge_two_distinct_full_articles() -> None:
    excerpt = " ".join(BODY.split()[:150]) + " Read more"
    group = [post("a", title=TITLE, content=BODY + " independent conclusion"),
             post("b", hours=96, title=TITLE, content=BODY + " another conclusion"),
             post("rss", hours=192, title=TITLE, content=excerpt)]
    assert ids(independent_artifact_groups(group)) == [["a"], ["b"], ["rss"]]


def test_short_boilerplate_prefix_does_not_group() -> None:
    boilerplate = "these are common introductory words shared by many sites"
    group = [post("a", title=TITLE, content=boilerplate + " unique one"),
             post("b", hours=96, title=TITLE, content=boilerplate + " unique two")]
    assert ids(independent_artifact_groups(group)) == [["a"], ["b"]]


def test_long_body_requires_title_of_at_least_eight_tokens() -> None:
    group = [post("a", title="Short shared title", content=BODY),
             post("b", hours=96, title="short shared title", content=BODY)]
    assert ids(independent_artifact_groups(group)) == [["a"], ["b"]]


def test_overlapping_url_and_long_echo_groups_are_unioned() -> None:
    group = [post("a", url="https://example.com/one"),
             post("b", hours=96, url="https://example.com/one", title=TITLE, content=BODY),
             post("c", hours=192, title=TITLE, content=BODY)]
    assert ids(independent_artifact_groups(group)) == [["a", "b", "c"]]


def test_permutation_and_duplicate_id_do_not_change_earliest_order() -> None:
    early = post("a", hours=1, title=TITLE, content=BODY)
    duplicate = post("a", hours=30, title=TITLE, content=BODY)
    later = post("z", hours=100, title=TITLE, content=BODY)
    lone = post("b", hours=2)
    expected = [["a", "z"], ["b"]]
    assert ids(independent_artifact_groups([later, lone, duplicate, early])) == expected
    assert ids(independent_artifact_groups([early, duplicate, later, lone])) == expected


def test_mixed_workspaces_rejected_even_for_same_post_id() -> None:
    with pytest.raises(ValueError, match="workspace"):
        independent_artifact_groups([post("a"), post("a", workspace="auto_hmi")])
