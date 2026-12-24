"""Stable subgroup identity follows overlapping evidence, once per prior row."""

import pytest

from worker.services.subgroup_identity import assign_subgroup_identities


def _candidate(docs, workspace="design"):
    return {"workspace_id": workspace, "doc_ids": docs}


def _trend(trend_id, key, docs, workspace="design"):
    return {"id": trend_id, "workspace_id": workspace, "cluster_key": key, "doc_ids": docs}


def _emerging(signal_id, key, docs, workspace="design"):
    return {"id": signal_id, "workspace_id": workspace, "signal_key": key, "doc_ids": docs}


def test_split_parent_identity_goes_to_only_best_child():
    parent = _trend("prior", "prior-key", ["a", "b", "c", "d"])
    result = assign_subgroup_identities(
        [_candidate(["a", "b", "c"]), _candidate(["a", "b", "d"])], [parent], []
    )
    assert result == [parent, None]
    assert result[0] is parent
    assert assign_subgroup_identities(
        [_candidate(["a", "b", "d"]), _candidate(["a", "b", "c"])], [parent], []
    ) == [None, parent]


def test_new_child_without_overlap_gets_no_prior_identity():
    old = _trend("prior", "prior-key", ["a", "b", "c"])
    assert assign_subgroup_identities([_candidate(["x", "y"])], [old], []) == [None]


def test_weak_overlap_cannot_inherit_even_with_no_competitor():
    old = _trend("prior", "prior-key", list("abcdefghij"))
    assert assign_subgroup_identities([_candidate(["a"])], [old], []) == [None]


def test_growth_from_three_to_four_retains_prior_identity():
    old = _trend("prior", "prior-key", ["a", "b", "c"])
    assert assign_subgroup_identities([_candidate(["a", "b", "c", "d"])], [old], []) == [old]


def test_tie_is_independent_of_prior_and_candidate_input_order():
    first = _trend("a-prior", "key-a", ["a", "b", "c"])
    second = _trend("z-prior", "key-z", ["a", "b", "c"])
    left = _candidate(["a", "b"])
    right = _candidate(["a", "c"])
    for priors in ([first, second], [second, first]):
        assert assign_subgroup_identities([left, right], priors, []) == [first, second]
        assert assign_subgroup_identities([right, left], priors, []) == [second, first]


def test_equal_jaccard_prefers_larger_intersection_before_prior_id():
    small = _trend("a-prior", "small", ["a", "c"])
    large = _trend("z-prior", "large", ["a", "b", "c", "d", "e", "f"])
    assert assign_subgroup_identities(
        [_candidate(["a", "b"])], [small, large], [], min_jaccard=0.3
    ) == [large]


def test_exact_duplicate_candidate_membership_is_rejected():
    with pytest.raises(ValueError, match="duplicate candidate"):
        assign_subgroup_identities(
            [_candidate(["a", "b", "a"]), _candidate(["b", "a"])], [], []
        )


def test_doc_ids_are_sets_for_overlap_and_empty_docs_do_not_match():
    old = _trend("prior", "prior-key", ["a", "b", "c"])
    assert assign_subgroup_identities([_candidate(["a", "a", "b"])], [old], []) == [old]
    assert assign_subgroup_identities([_candidate([])], [old], []) == [None]


def test_workspace_boundary_excludes_foreign_prior_with_identical_docs():
    foreign = _trend("foreign", "foreign-key", ["a", "b"], "ai_trends")
    local = _trend("local", "local-key", ["a", "b"], "design")
    assert assign_subgroup_identities([_candidate(["a", "b"])], [foreign, local], []) == [local]
    assert assign_subgroup_identities([_candidate(["a", "b"])], [foreign], []) == [None]


def test_aliases_with_shared_prior_key_prefer_trend_over_emerging():
    trend = _trend("trend-id", "shared-key", ["a", "b", "c"])
    emerging = _emerging("emerging-id", "shared-key", ["a", "b", "c"])
    for trends, emergings in (([trend], [emerging]), ([trend], list(reversed([emerging])))):
        assert assign_subgroup_identities([_candidate(["a", "b", "c"])], trends, emergings) == [trend]


def test_current_emerging_alias_can_match_but_returns_canonical_trend_identity():
    trend = _trend("trend-id", "shared-key", ["a", "b", "c", "d", "e", "f"])
    emerging = _emerging("emerging-id", "shared-key", ["a", "b", "c"])
    assert assign_subgroup_identities(
        [_candidate(["a", "b"])], [trend], [emerging]
    ) == [trend]


def test_aliases_share_one_identity_across_competing_children():
    trend = _trend("trend-id", "shared-key", ["a", "b", "c", "d", "e", "f"])
    emerging = _emerging("emerging-id", "shared-key", ["a", "b", "c"])
    assert assign_subgroup_identities(
        [_candidate(["a", "b"]), _candidate(["c", "d", "e", "f"])],
        [trend], [emerging],
    ) == [None, trend]


def test_same_prior_id_under_multiple_keys_cannot_be_assigned_twice():
    first = _trend("same-id", "a-key", ["a", "b"])
    alias = _trend("same-id", "z-key", ["x", "y"])
    assert assign_subgroup_identities(
        [_candidate(["a", "b"]), _candidate(["x", "y"])], [alias, first], []
    ) == [first, None]


def test_emerging_prior_can_supply_identity_when_no_trend_exists():
    emerging = _emerging("emerging-id", "emerging-key", ["a", "b"])
    assert assign_subgroup_identities([_candidate(["a", "b"])], [], [emerging]) == [emerging]
